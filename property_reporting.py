"""Read-only property reports, with independent live staff grants."""
from urllib.parse import urlsplit
from datetime import datetime, time
from zoneinfo import ZoneInfo
from flask import Blueprint, abort, g, request, jsonify, render_template, current_app, redirect, url_for
from board_auth import BOARD_AUTH_MODE, connect_auth, audit
from psycopg.rows import dict_row

PROPERTY = 'VIEWINGS_PROPERTY'
ATTENDEES = 'VIEWINGS_ATTENDEES'
PERFORMANCE = 'VIEWINGS_PERFORMANCE'
FIELDS = [('property_access','Property access'),('communal_key','Communal key / fob'),('water_on','Water on'),('power_on','Power on'),('accommodation','Accommodation'),('auction_board','Auction board'),('rear_garden','Rear garden access'),('other_concerns','Other concerns'),('property_comments','Comments')]

def permissions():
    if hasattr(g, 'viewing_report_permissions'):
        return g.viewing_report_permissions
    user = getattr(g, 'board_user', None)
    result = set()
    if BOARD_AUTH_MODE == 'USER' and user and getattr(g, 'board_identity_type', None) == 'USER':
        try:
            with connect_auth() as conn:
                rows = conn.execute('''SELECT b.board_code FROM public.auth_board_access a
                    JOIN public.auth_boards b ON b.id=a.board_id
                    JOIN public.auth_identities i ON i.id=a.identity_id
                    WHERE i.id=%s AND i.identity_type='USER' AND i.is_active
                      AND b.is_active AND b.board_code IN (%s,%s,%s)''', (user['id'], PROPERTY, ATTENDEES, PERFORMANCE)).fetchall()
                result = {r['board_code'] for r in rows}
        except Exception:
            current_app.logger.exception('Reporting permission lookup failed')
            # Keep operational board available, but deny reporting access.
    g.viewing_report_permissions = result
    return result

def require(code):
    if code not in permissions():
        abort(403)

def audit_read(kind, **details):
    try:
        with connect_auth() as conn:
            audit(conn, kind, g.board_user['id'], details)
    except Exception:
        current_app.logger.exception('Reporting access audit failed')
        abort(503)

def safe_listing(value):
    if not isinstance(value, str) or not value or any(ord(c)<33 or ord(c)==127 for c in value) or '\\' in value:
        return None
    try:
        u = urlsplit(value)
        return value if u.scheme.lower() in ('https','http') and u.hostname and not u.username and not u.password else None
    except ValueError:
        return None

LONDON = ZoneInfo('Europe/London')

def display_timestamp(value):
    if value is None:
        return '—'
    if value.tzinfo is None:
        value = value.replace(tzinfo=LONDON)
    return value.astimezone(LONDON).strftime('%H:%M (%d %b %y)')

def display_time(value):
    return value.strftime('%H:%M') if value else '—'

def split_visits(visits, now):
    # Actual activity overrides the planned start; cancelled/non-active records
    # remain visible in history, not in the upcoming appointment list.
    local_now = now.astimezone(LONDON).replace(tzinfo=None)
    history, upcoming = [], []
    def key(v):
        return (v['scheduled_date'], v['scheduled_start'] or time.min, v['viewing_id'])
    for v in visits:
        start = datetime.combine(v['scheduled_date'], v['scheduled_start'] or time.min)
        if (v['schedule_status'] == 'ACTIVE' and start > local_now
                and not v['arrival_event_at'] and not v['completion_event_at']):
            upcoming.append(v)
        else:
            history.append(v)
    return sorted(history, key=key, reverse=True), sorted(upcoming, key=key)

def register_property_reporting(app, db_connect):
    bp = Blueprint('property_reporting', __name__)
    app.add_template_filter(display_timestamp, 'report_timestamp')
    app.add_template_filter(display_time, 'report_time')
    @app.before_request
    def protect_form_review():
        # Existing review queue contains full answers including attendee PII.
        # Gate all review endpoints, including identity administration.
        if request.path == '/review' or request.path.startswith('/review/') or request.path == '/api/review' or request.path.startswith('/api/review/'):
            require(ATTENDEES)
            if request.method == 'GET' and request.path == '/api/review/forms':
                audit_read('ATTENDEE_REVIEW_ACCESS')

    @app.context_processor
    def report_permissions_context():
        # Only queried by templates which request these values.
        return {'report_permissions': permissions}

    def get_lot(cur, lot_id):
        cur.execute('''SELECT l.id, l.lot_number AS lot, l.address, l.postcode,
            l.listing_url, l.campaign_id, c.campaign_name, c.client_name
            FROM public.viewing_lots l JOIN public.viewing_campaigns c ON c.id=l.campaign_id
            WHERE l.id=%s''',(lot_id,))
        lot = cur.fetchone()
        if not lot: abort(404)
        return dict(lot, safe_url=safe_listing(lot['listing_url']))

    @bp.get('/reports/properties')
    def property_register():
        require(PROPERTY)
        campaign_id = request.args.get('campaign_id', type=int)
        lot_id = request.args.get('lot_id', type=int)
        with db_connect(row_factory=dict_row) as conn, conn.cursor() as cur:
            cur.execute('''SELECT id, campaign_name, client_name, status
                FROM public.viewing_campaigns
                ORDER BY (status='ACTIVE') DESC, created_at DESC, id DESC''')
            campaigns = cur.fetchall()
            if campaign_id is None and campaigns:
                campaign_id = campaigns[0]['id']
            if campaign_id is not None and not any(c['id']==campaign_id for c in campaigns):
                abort(404)
            lots = []
            if campaign_id is not None:
                cur.execute('''SELECT id, lot_number, address, postcode
                    FROM public.viewing_lots WHERE campaign_id=%s
                    ORDER BY CASE WHEN lot_number ~ '^[0-9]+' THEN
                        substring(lot_number from '^[0-9]+')::numeric END NULLS LAST,
                        upper(lot_number), id''',(campaign_id,))
                lots = cur.fetchall()
            if lot_id is not None:
                if not any(l['id']==lot_id for l in lots): abort(404)
                return redirect(url_for('property_reporting.history', lot_id=lot_id))
        return render_template('property_register.html', campaigns=campaigns,
                               campaign_id=campaign_id, lots=lots)

    def property_rows(cur, column, value):
        # column is selected exclusively by internal callers.
        assert column in ('viewing_id','lot_id')
        cur.execute('''SELECT submission_id, viewing_id, submitted_at, received_at, ''' + ', '.join(k for k,_ in FIELDS) + '''
            FROM public.v_viewing_property_history WHERE '''+column+'''=%s
            AND duplicate_of_viewing_id IS NULL ORDER BY submitted_at DESC NULLS LAST, submission_id DESC''',(value,))
        return cur.fetchall()

    @bp.get('/api/viewings/<int:viewing_id>/property-report')
    def current_property(viewing_id):
        require(PROPERTY)
        with db_connect(row_factory=dict_row) as conn, conn.cursor() as cur:
            cur.execute('SELECT lot_id FROM public.v_viewing_report_summary WHERE viewing_id=%s',(viewing_id,))
            v=cur.fetchone()
            if not v: abort(404)
            rows=property_rows(cur,'viewing_id',viewing_id)
            lot=get_lot(cur,v['lot_id']) if v['lot_id'] is not None else None
        return jsonify(reports=[{'submission_id':r['submission_id'],'submitted_at':r['submitted_at'].isoformat() if r['submitted_at'] else None,'fields':[[label,r[key]] for key,label in FIELDS]} for r in rows],listing_url=lot['safe_url'] if lot else None)

    @bp.get('/properties/<int:lot_id>')
    def history(lot_id):
        require(PROPERTY)
        with db_connect(row_factory=dict_row) as conn, conn.cursor() as cur:
            lot=get_lot(cur,lot_id)
            cur.execute('''SELECT v.viewing_id, v.scheduled_date, v.scheduled_start, v.scheduled_end, v.agent_callsign,
                agent_name.agent_firstname, v.schedule_status, v.arrival_event_at, v.completion_event_at,
                v.attendee_report_count, v.attendance_state, v.reporting_complete
                FROM public.v_viewing_report_summary v
                LEFT JOIN LATERAL (
                    SELECT CASE WHEN COUNT(*) = 1
                                THEN MAX(NULLIF(TRIM(a.driver_firstname), ''))
                           END AS agent_firstname
                    FROM public.viewing_agents_import a
                    WHERE a.is_active = TRUE
                      AND NULLIF(UPPER(TRIM(a.driver_callsign)), '') =
                          NULLIF(UPPER(TRIM(v.agent_callsign)), '')
                ) agent_name ON TRUE
                WHERE v.lot_id=%s
                ORDER BY v.scheduled_date DESC, v.scheduled_start DESC NULLS LAST, v.viewing_id DESC''',(lot_id,))
            visits=cur.fetchall()
            reports=property_rows(cur,'lot_id',lot_id)
        grouped={}
        for r in reports: grouped.setdefault(r['viewing_id'],[]).append(r)
        history_visits, upcoming_visits = split_visits(visits, datetime.now(LONDON))
        return render_template('property_history.html',lot=lot,visits=visits,history_visits=history_visits,upcoming_visits=upcoming_visits,reports=grouped,fields=FIELDS,
            total=sum(v['attendee_report_count'] or 0 for v in visits),can_attendees=ATTENDEES in permissions())

    def attendee_page(column,value):
        require(ATTENDEES)
        assert column in ('viewing_id','lot_id')
        audit_read('ATTENDEE_DETAILS_ACCESS',scope=column,reference=value)
        with db_connect(row_factory=dict_row) as conn, conn.cursor() as cur:
            if column=='lot_id':
                lot=get_lot(cur,value)
            else:
                cur.execute('SELECT lot_id,lot,address,postcode,campaign_name FROM public.v_viewing_report_summary WHERE viewing_id=%s',(value,))
                v=cur.fetchone()
                if not v: abort(404)
                lot=get_lot(cur,v['lot_id']) if v['lot_id'] is not None else dict(v,id=None)
            cur.execute('''SELECT submission_id, viewing_id, scheduled_date, scheduled_start, submitted_at,
                attendee_name, attendee_telephone, attendee_email, reason_for_viewing
                FROM public.v_viewing_attendees WHERE '''+column+'''=%s AND duplicate_of_viewing_id IS NULL
                ORDER BY scheduled_date DESC, scheduled_start DESC NULLS LAST, submitted_at, submission_id''',(value,))
            rows=cur.fetchall()
        return render_template('property_attendees.html',lot=lot,rows=rows,scope=column,reference=value,can_property=PROPERTY in permissions())

    @bp.get('/properties/<int:lot_id>/attendees')
    def lot_attendees(lot_id): return attendee_page('lot_id',lot_id)
    @bp.get('/viewings/<int:viewing_id>/attendees')
    def viewing_attendees(viewing_id): return attendee_page('viewing_id',viewing_id)
    from performance_reporting import register_performance
    register_performance(bp, db_connect, require)

    @bp.get('/hub')
    def hub():
        if BOARD_AUTH_MODE != 'USER' or getattr(g, 'board_identity_type', None) != 'USER': abort(403)
        return render_template('viewings_hub.html', grants=permissions())

    app.register_blueprint(bp)
