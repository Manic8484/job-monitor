"""Shared, fail-closed board authentication for Flask/Cloud Run.

Requires Firebase Authentication with Google provider, pre-authorised identities in
operations.public.auth_identities and OPERATIONS_MONITOR grant in auth_board_access.
"""
from __future__ import annotations

import os
import ipaddress
import re
from datetime import datetime, timezone
from functools import wraps
from urllib.parse import quote, urlparse, urlsplit

import firebase_admin
from firebase_admin import auth as firebase_auth
import psycopg
from psycopg.rows import dict_row
from flask import Blueprint, abort, g, jsonify, make_response, redirect, render_template, request, url_for
from itsdangerous import BadSignature, SignatureExpired, URLSafeTimedSerializer

BOARD_CODE = 'OPERATIONS_MONITOR'
# Select one authentication mode per Cloud Run deployment, using the same image.
# The existing staff service defaults to USER to preserve Google sign-in.
BOARD_AUTH_MODE = os.getenv('BOARD_AUTH_MODE', 'USER').strip().upper()
if BOARD_AUTH_MODE not in ('USER', 'DEVICE'):
    raise RuntimeError('BOARD_AUTH_MODE must be USER or DEVICE')
COOKIE_NAME = '__Host-board_session'
SESSION_SECONDS = 8 * 60 * 60


def connect_auth():
    instance = os.environ['INSTANCE_CONNECTION_NAME']
    password = os.environ['AUTH_DB_PASSWORD']
    return psycopg.connect(
        host=f'/cloudsql/{instance}',
        dbname=os.getenv('AUTH_DB_NAME', 'operations'),
        user=os.environ['AUTH_DB_USER'],
        password=password,
        row_factory=dict_row,
        connect_timeout=8,
    )


def serializer():
    secret = os.environ.get('BOARD_SESSION_SECRET', '')
    if len(secret) < 32:
        raise RuntimeError('BOARD_SESSION_SECRET must be at least 32 characters')
    return URLSafeTimedSerializer(secret, salt='operations-monitor-board-session-v1')


def client_ip():
    """Use Cloud Run's last X-Forwarded-For entry when available.

    Google Front End appends the connecting client address. Earlier entries can
    be supplied by the caller and must not be trusted as the original client.
    This is indicative operational information, not a strong identity proof.
    """
    if os.environ.get('K_SERVICE'):
        forwarded = request.headers.get('X-Forwarded-For', '')
        if forwarded:
            candidate = forwarded.split(',')[-1].strip()
            try:
                return str(ipaddress.ip_address(candidate))
            except ValueError:
                pass
    try:
        return str(ipaddress.ip_address(request.remote_addr))
    except (ValueError, TypeError):
        return None


def audit(conn, event_type, identity_id=None, details=None):
    # Never record full URLs, query strings, cookies or authentication tokens.
    conn.execute('''INSERT INTO public.auth_audit
                    (identity_id, board_code, event_type, ip_address, details)
                    VALUES (%s,%s,%s,%s,%s::jsonb)''',
                 (identity_id, BOARD_CODE, event_type, client_ip(), __import__('json').dumps(details or {})))


def firebase_app():
    if firebase_admin._apps:
        return firebase_admin.get_app()
    return firebase_admin.initialize_app(options={'projectId': os.environ.get('FIREBASE_PROJECT_ID', 'warehouse-483921')})


def find_authorised(conn, uid):
    return conn.execute('''SELECT i.id, i.email, i.display_name
          FROM public.auth_identities i
          JOIN public.auth_board_access ba ON ba.identity_id=i.id
          JOIN public.auth_boards b ON b.id=ba.board_id
          WHERE i.identity_type='USER' AND i.is_active
            AND i.firebase_uid=%s AND b.board_code=%s AND b.is_active''', (uid, BOARD_CODE)).fetchone()


def require_origin():
    # Browser writes must carry a same-origin Origin header.
    origin = request.headers.get('Origin')
    if not origin:
        abort(403)
    u = urlparse(origin)
    if u.scheme != 'https' or u.netloc != request.host:
        abort(403)


def is_board_page(path):
    return (path in ('/', '/board', '/board/nhs', '/warehouse-tasks')
            or re.fullmatch(r'/warehouse-tasks/[^/]+', path) is not None)


def safe_board_destination(value):
    """Only permit local, known board pages as post-login destinations."""
    fallback = url_for('board')
    if not isinstance(value, str) or not value.startswith('/') or len(value) > 4096:
        return fallback
    if value.startswith('//') or '\\' in value or any(ord(c) < 32 or ord(c) == 127 for c in value):
        return fallback
    try:
        parsed = urlsplit(value)
    except ValueError:
        return fallback
    if parsed.scheme or parsed.netloc or parsed.fragment or not is_board_page(parsed.path):
        return fallback
    # Reject encoded separators, dot segments and other ambiguous path forms.
    if '%' in parsed.path or any(part in ('.', '..') for part in parsed.path.split('/')):
        return fallback
    return parsed.path + ('?' + parsed.query if parsed.query else '')


def init_board_auth(app):
    bp = Blueprint('board_auth', __name__)

    @bp.get('/auth/login')
    def login():
        destination = safe_board_destination(request.args.get('next'))
        if getattr(g, 'board_user', None):
            return redirect(destination)
        config = {key: os.environ.get('FIREBASE_WEB_' + env, '') for key, env in [
            ('apiKey', 'API_KEY'), ('authDomain', 'AUTH_DOMAIN'),
            ('projectId', 'PROJECT_ID'), ('appId', 'APP_ID')]}
        if not all(config.values()):
            return 'Firebase web configuration is missing', 503
        return render_template('auth_login.html', firebase_config=config, destination=destination)

    @bp.post('/auth/session')
    def create_session():
        require_origin()
        raw = request.get_json(silent=True) or {}
        id_token = raw.get('idToken', '')
        if not isinstance(id_token, str) or len(id_token) > 10000 or not id_token:
            return jsonify(error='Missing or invalid token'), 401
        try:
            firebase_app()
            claims = firebase_auth.verify_id_token(id_token, check_revoked=True)
        except Exception:
            app.logger.warning('Firebase ID token verification failed', exc_info=False)
            return jsonify(error='Google authentication failed'), 401
        if (not claims.get('email_verified')
                or claims.get('firebase', {}).get('sign_in_provider') != 'google.com'):
            return jsonify(error='A verified Google sign-in is required'), 403
        uid = claims['uid']
        email = claims['email'].strip()
        try:
            with connect_auth() as conn:
                # Acquire an identity by UID first; a UID already assigned to an
                # identity must never be silently switched to another email.
                identity = conn.execute('''SELECT id, firebase_uid, email, is_active
                    FROM public.auth_identities
                    WHERE identity_type='USER' AND firebase_uid=%s FOR UPDATE''', (uid,)).fetchone()
                if identity is None:
                    identity = conn.execute('''SELECT id, firebase_uid, email, is_active
                        FROM public.auth_identities
                        WHERE identity_type='USER' AND lower(email)=lower(%s)
                        FOR UPDATE''', (email,)).fetchone()
                if not identity or not identity['is_active'] or identity['firebase_uid'] not in (None, uid):
                    audit(conn, 'ACCESS_DENIED', details={'reason': 'not_registered'})
                    return jsonify(error='This Google account is not authorised'), 403
                granted = conn.execute('''SELECT 1 FROM public.auth_board_access ba
                    JOIN public.auth_boards b ON b.id=ba.board_id
                    WHERE ba.identity_id=%s AND b.board_code=%s AND b.is_active''',
                    (identity['id'], BOARD_CODE)).fetchone()
                if not granted:
                    audit(conn, 'ACCESS_DENIED', identity['id'], {'reason': 'no_board_grant'})
                    return jsonify(error=f'{BOARD_CODE} permission not granted'), 403
                # Keep email as an administrative identifier; do not silently
                # change an approved email if the Google identity changes it.
                if identity['firebase_uid'] is None:
                    conn.execute('''UPDATE public.auth_identities SET firebase_uid=%s,
                         last_authenticated_at=now() WHERE id=%s AND firebase_uid IS NULL''', (uid, identity['id']))
                else:
                    conn.execute('''UPDATE public.auth_identities SET last_authenticated_at=now()
                         WHERE id=%s''', (identity['id'],))
                audit(conn, 'LOGIN_SUCCESS', identity['id'])
                conn.commit()
        except Exception:
            app.logger.exception('Authentication database unavailable')
            return jsonify(error='Authentication service unavailable'), 503
        token = serializer().dumps({'uid': uid, 'board_access_logged': False})
        response = make_response(jsonify(ok=True, redirect=safe_board_destination(raw.get('next'))))
        response.set_cookie(COOKIE_NAME, token, secure=True, httponly=True,
                            samesite='Lax', max_age=SESSION_SECONDS, path='/')
        return response

    @bp.post('/auth/logout')
    def logout():
        require_origin()
        response = make_response(jsonify(ok=True))
        response.delete_cookie(COOKIE_NAME, path='/', secure=True, httponly=True, samesite='Lax')
        return response

    app.register_blueprint(bp)
    from device_sessions import bp as device_bp, identity as device_identity
    app.register_blueprint(device_bp)

    @app.before_request
    def protect():
        g.board_user = None
        
        if request.path.startswith('/v1/viewing-mileage/'):
            app.logger.warning(
                "MILEAGE_AUTH_TRACE path=%s blueprint=%s endpoint=%s",
                request.path,
                request.blueprint,
                request.endpoint
            )

        # Exact machine routes retain their ingest-token checks.
        machine_paths = {
            '/job-monitor-email', '/freedom-email', '/freedom-arrived',
            '/job-note', '/job-media', '/job-whatsapp',
            '/warehouse-task-email', '/ops-note-email',
        }
        if request.path in machine_paths and request.method == 'POST':
            # Devices must never become unattended ingestion gateways.
            if BOARD_AUTH_MODE == 'DEVICE':
                return jsonify(error='Ingestion unavailable on device service'), 404
            # USER endpoints independently require the configured X-Ingest-Token.
            return None
        if request.path == '/health' and request.method == 'GET':
            return None
        # The viewing mileage blueprint validates its own dedicated API key
        # (X-Mileage-Api-Key). Do not impose interactive Firebase/session auth
        # on its Excel client requests. Limit this exception to routes that
        # actually belong to the registered blueprint, not an arbitrary prefix.
        if (request.blueprint == 'viewing_mileage'
                and request.path.startswith('/v1/viewing-mileage/')):
            return None
        # Media, warehouse pages and task write APIs all require normal board auth.
        # Warehouse Tasks pages, operative queues, task-detail API and queue
        # reorder writes now require the same authenticated board identity as
        # the main Operations Monitor. No warehouse-route authentication bypass.
        # Login endpoints belong to one authentication mode only. A DEVICE
        # deployment never exposes the Firebase sign-in API or template.
        user_routes = ('/auth/login', '/auth/session', '/auth/logout')
        device_routes = ('/auth/device/start', '/auth/device/callback')
        if BOARD_AUTH_MODE == 'DEVICE' and request.path in user_routes:
            return jsonify(error='Route not available on device service'), 404
        if BOARD_AUTH_MODE == 'USER' and request.path in device_routes:
            return jsonify(error='Route not available on staff service'), 404
        if request.path.startswith('/static/') or request.path in user_routes + device_routes:
            return None

        if BOARD_AUTH_MODE == 'DEVICE':
            try:
                device = device_identity()
            except Exception:
                app.logger.exception('Device permission check failed')
                return jsonify(error='Authentication service unavailable'), 503
            if device:
                if request.method not in ('GET', 'HEAD', 'OPTIONS'):
                    require_origin()
                g.board_user = device
                g.board_identity_type = 'DEVICE'
                g.machine_authenticated = True
                return None
            # Send actual browser navigations to the broker. API / media
            # requests return JSON 401, never a login page in an image or fetch.
            if request.method == 'GET' and (
                request.path in ('/', '/board', '/board/nhs')
                or (request.accept_mimetypes.accept_html
                    and request.accept_mimetypes['text/html'] > request.accept_mimetypes['application/json']
                    and not request.path.startswith(('/api/', '/job-media/', '/v1/')))
            ):
                return redirect(url_for('device_sessions.start'))
            return jsonify(error='Device authentication required'), 401

        # USER deployment: only Firebase user cookies are accepted. A stale
        # device cookie cannot silently override the staff login.
        token = request.cookies.get(COOKIE_NAME)
        uid = None
        claims = {}
        if token:
            try:
                claims = serializer().loads(token, max_age=SESSION_SECONDS)
                if isinstance(claims, dict):
                    uid = claims.get('uid')
                else:
                    claims = {}
            except (BadSignature, SignatureExpired):
                pass
        if not isinstance(uid, str) or not uid:
            if request.method == 'GET' and is_board_page(request.path):
                destination = quote(request.path, safe='/')
                if request.query_string:
                    destination += '?' + request.query_string.decode('ascii', errors='replace')
                return redirect(url_for('board_auth.login', next=safe_board_destination(destination)))
            return jsonify(error='Authentication required'), 401
        if request.method not in ('GET', 'HEAD', 'OPTIONS'):
            require_origin()
        try:
            with connect_auth() as conn:
                user = find_authorised(conn, uid)
                if user:
                    g.board_user = dict(user)
                    # One access audit per browser authentication session,
                    # not on every automatic board refresh. Permission checks
                    # still happen on every request.
                    if (request.method == 'GET'
                            and is_board_page(request.path) and request.path != '/'
                            and claims.get('board_access_logged') is not True):
                        audit(conn, 'BOARD_ACCESS', user['id'])
                        g.mark_board_access_logged = True
                    conn.commit()
                else:
                    audit(conn, 'ACCESS_DENIED', details={'reason': 'permission_or_account_revoked'})
                    conn.commit()
        except Exception:
            app.logger.exception('Board permission check failed')
            return jsonify(error='Authentication service unavailable'), 503
        if not g.board_user:
            return jsonify(error='Permission denied'), 403
        return None

    @app.after_request
    def private_headers(response):
        # Upgrade the existing signed session cookie after the first board
        # visit. Subsequent 30-second refreshes will not re-audit the visit.
        if (getattr(g, 'mark_board_access_logged', False)
                and 200 <= response.status_code < 400):
            current = request.cookies.get(COOKIE_NAME)
            if current:
                try:
                    claims = serializer().loads(current, max_age=SESSION_SECONDS)
                    if isinstance(claims, dict) and claims.get('uid'):
                        claims['board_access_logged'] = True
                        response.set_cookie(
                            COOKIE_NAME, serializer().dumps(claims),
                            secure=True, httponly=True, samesite='Lax',
                            max_age=SESSION_SECONDS, path='/')
                except (BadSignature, SignatureExpired):
                    pass
        if request.path not in ('/static/',) and not request.path.startswith('/static/'):
            response.headers['Cache-Control'] = 'no-store'
        response.headers['X-Content-Type-Options'] = 'nosniff'
        response.headers['Referrer-Policy'] = 'same-origin'
        return response
