"""Management-only performance dashboard over the verified reporting view."""
from datetime import datetime, date, timedelta
from zoneinfo import ZoneInfo
from flask import abort, render_template, request
from psycopg.rows import dict_row

BASELINE = date(2026, 12, 2)
PERFORMANCE = 'VIEWINGS_PERFORMANCE'
PERIODS = [('week','This week'),('last_week','Last week'),('auction','This auction'),('last_auction','Last auction'),('overall','Overall')]

# Denominators are appointment counts, except data capture which uses fields.
METRICS = [('arrival','Arrival'),('closure','Closure'),('property','Property'),('capture','Data capture')]

def summarise(rows):
    eligible = [r for r in rows if r['timekeeping_eligible']]
    n = len(rows)
    out = dict(allocated=n, done=sum(r['completion_event_at'] is not None for r in rows),
        early=sum(r['arrival_result']=='EARLY' for r in eligible),
        on_time=sum(r['arrival_result']=='ON_TIME' for r in eligible),
        late=sum(r['arrival_result']=='LATE' for r in eligible),
        missing=sum(r['arrival_result']=='MISSING' for r in eligible),
        closure_late=sum(r['closure_result']=='LATE' for r in eligible),
        closure_missing=sum(r['closure_result']=='MISSING' for r in eligible),
        property_late=sum(r['property_result']=='LATE' for r in rows),
        property_missing=sum(r['property_result']=='MISSING' for r in rows),
        attendees=sum(r['attendee_count'] for r in rows))
    out['scores'] = {
        'arrival': (out['early']+out['on_time'], len(eligible)),
        'closure': (sum(r['closure_result']=='ON_TIME' for r in eligible),len(eligible)),
        'property': (sum(r['property_result']=='ON_TIME' for r in rows),n),
        'capture': (sum(r['captured_fields'] for r in rows),sum(r['possible_fields'] for r in rows))}
    out['fields'] = [(label,sum(r[key] for r in rows),out['attendees']) for key,label in [('name_count','Name'),('phone_count','Telephone'),('email_count','Email'),('reason_count','Reason')]]
    return out

def pct(pair):
    return round(100*pair[0]/pair[1],1) if pair[1] else None

def register_performance(bp, db_connect, require):
    @bp.get('/reports/performance')
    def performance():
        require(PERFORMANCE)
        period=request.args.get('period','auction')
        if period not in dict(PERIODS): abort(400)
        sort=request.args.get('sort','agent')
        if sort not in ('agent','done','arrival','closure','property','capture'): abort(400)
        driver=request.args.get('driver')
        today=datetime.now(ZoneInfo('Europe/London')).date()
        monday=today-timedelta(days=today.weekday())
        with db_connect(row_factory=dict_row) as conn, conn.cursor() as cur:
            cur.execute('''SELECT id,campaign_name FROM public.viewing_campaigns
                WHERE status='ACTIVE' ORDER BY created_at DESC,id DESC LIMIT 1''')
            current=cur.fetchone()
            cur.execute('''SELECT schedule_campaign_id,schedule_campaign_name,MAX(scheduled_date) AS last_date
                FROM public.v_viewing_performance_detail WHERE scheduled_date >= %s
                AND schedule_campaign_id IS NOT NULL GROUP BY schedule_campaign_id,schedule_campaign_name
                ORDER BY last_date DESC,schedule_campaign_id DESC''',(BASELINE,))
            campaigns=cur.fetchall()
            if current is None and campaigns:
                current={'id':campaigns[0]['schedule_campaign_id'],'campaign_name':campaigns[0]['schedule_campaign_name']}
            previous=next((c for c in campaigns if current and c['schedule_campaign_id']!=current['id']),None)
            clauses=['scheduled_date >= %s','reporting_deadline <= now()']; args=[BASELINE]
            caption=dict(PERIODS)[period]
            if period=='week':
                clauses.append('scheduled_date >= %s AND scheduled_date <= %s'); args.extend([monday,today])
            elif period=='last_week':
                clauses.append('scheduled_date >= %s AND scheduled_date < %s'); args.extend([monday-timedelta(days=7),monday])
            elif period in ('auction','last_auction'):
                chosen=current if period=='auction' else previous
                if chosen:
                    cid=chosen['id'] if period=='auction' else chosen['schedule_campaign_id']
                    caption=chosen['campaign_name'] if period=='auction' else chosen['schedule_campaign_name']
                    clauses.append('schedule_campaign_id = %s'); args.append(cid)
                else:
                    clauses.append('FALSE'); caption+=' — no eligible campaign'
            cur.execute('''SELECT viewing_id,driver_reference,agent_callsign,driver_firstname,driver_lastname,
                scheduled_date,scheduled_start,scheduled_end,lot,lot_id,arrival_event_at,completion_event_at,
                first_property_submitted_at,arrival_result,closure_result,property_result,timekeeping_eligible,
                arrival_variance_seconds,closure_variance_seconds,property_variance_seconds,
                attendee_count,name_count,phone_count,email_count,reason_count,captured_fields,possible_fields
                FROM public.v_viewing_performance_detail WHERE '''+' AND '.join(clauses)+'''
                ORDER BY scheduled_date DESC,scheduled_start DESC,viewing_id DESC''',args)
            rows=cur.fetchall()
        grouped={}; unresolved=0
        for r in rows:
            if r['driver_reference'] is None:
                unresolved+=1; continue
            grouped.setdefault(r['driver_reference'],[]).append(r)
        agents=[]
        for ref, items in grouped.items():
            latest=items[0]; a=summarise(items)
            a.update(ref=ref, callsign=latest['agent_callsign'], name=' '.join(filter(None,[latest['driver_firstname'],latest['driver_lastname']])))
            agents.append(a)
        agents.sort(key=lambda a:(a['callsign'] or '',a['ref']))
        if sort=='done': agents.sort(key=lambda a:-a['done'])
        elif sort!='agent': agents.sort(key=lambda a:(pct(a['scores'][sort]) is None,pct(a['scores'][sort]) or 0))
        selected=next((a for a in agents if a['ref']==driver),None)
        if driver and not selected: abort(404)
        total=summarise([r for items in grouped.values() for r in items])
        return render_template('performance.html',periods=PERIODS,period=period,sort=sort,caption=caption,
            agents=agents,total=total,metrics=METRICS,pct=pct,baseline=BASELINE,unresolved=unresolved,
            selected=selected,details=grouped.get(driver,[]),generated=datetime.now(ZoneInfo('Europe/London')))
