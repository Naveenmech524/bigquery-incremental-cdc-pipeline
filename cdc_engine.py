"""Small, deterministic CDC state application using SQLite.
The source emits strictly increasing integer sequences per order key.
"""
import csv
import re
import sqlite3
from collections import Counter
from pathlib import Path

FIELDS=['order_id','seq','op','customer_id','amount_cents']
CREATE_STATE="""CREATE TABLE IF NOT EXISTS order_state (
    order_id TEXT PRIMARY KEY, last_seq INTEGER NOT NULL,
    last_op TEXT NOT NULL CHECK(last_op IN ('I','U','D')),
    customer_id TEXT, amount_cents INTEGER, is_deleted INTEGER NOT NULL
)"""


def read_batch(path):
    events=[]
    with Path(path).open(encoding='utf-8-sig',newline='') as f:
        reader=csv.DictReader(f,strict=True)
        if reader.fieldnames!=FIELDS:
            raise ValueError('Unexpected CSV header')
        for row in reader:
            if None in row or any(v is None for v in row.values()):
                raise ValueError(f'Incorrect field count at line {reader.line_num}')
            order,seq,op,customer,amount=(row[k].strip() for k in FIELDS)
            if not re.fullmatch(r'O[0-9]{3,10}',order):
                raise ValueError(f'Invalid order_id at line {reader.line_num}')
            if not re.fullmatch(r'[0-9]{1,18}',seq) or int(seq)<1:
                raise ValueError(f'Invalid sequence at line {reader.line_num}')
            if op not in {'I','U','D'}:
                raise ValueError(f'Invalid operation at line {reader.line_num}')
            if op=='D':
                if customer or amount:
                    raise ValueError('Delete events must have blank payloads')
                customer,amount=None,None
            else:
                if not re.fullmatch(r'C[0-9]{3,10}',customer):
                    raise ValueError('Invalid customer ID')
                if not re.fullmatch(r'[0-9]{1,12}',amount) or int(amount)<=0:
                    raise ValueError('Invalid amount')
                amount=int(amount)
            events.append((order,int(seq),op,customer,amount))
    return events


def apply_batch(conn, events):
    """Apply each key's latest state atomically; keep delete tombstones."""
    unique={}
    for event in events:
        key=event[:2]
        if key in unique and unique[key]!=event:
            raise ValueError(f'Conflicting payloads for key/sequence {key}')
        unique[key]=event
    latest={}
    for event in unique.values():
        key=event[0]
        if key not in latest or event[1]>latest[key][1]:
            latest[key]=event
    counters=Counter()
    with conn:
        conn.execute('BEGIN IMMEDIATE')
        conn.execute(CREATE_STATE)
        # Compare all events at today's stored sequence, not only the latest batch event.
        for order,seq,op,customer,amount in unique.values():
            stored=conn.execute('SELECT last_seq,last_op,customer_id,amount_cents FROM order_state WHERE order_id=?',(order,)).fetchone()
            if stored and seq==stored[0] and (op,customer,amount)!=tuple(stored[1:]):
                raise ValueError(f'Conflicting replay for {order} sequence {seq}')
        for order,seq,op,customer,amount in latest.values():
            stored=conn.execute('SELECT last_seq,is_deleted FROM order_state WHERE order_id=?',(order,)).fetchone()
            if stored and seq<=stored[0]:
                counters['stale_or_replay_keys']+=1
                continue
            if stored is None:
                counters['new_state_keys']+=1
            else:
                counters['updated_state_keys']+=1
            if op=='D':
                counters['applied_delete_keys']+=1
            conn.execute("""INSERT INTO order_state(order_id,last_seq,last_op,customer_id,amount_cents,is_deleted)
                VALUES(?,?,?,?,?,?)
                ON CONFLICT(order_id) DO UPDATE SET
                last_seq=excluded.last_seq,last_op=excluded.last_op,customer_id=excluded.customer_id,
                amount_cents=excluded.amount_cents,is_deleted=excluded.is_deleted
                WHERE excluded.last_seq>order_state.last_seq""",
                (order,seq,op,customer,amount,int(op=='D')))
        states=conn.execute('SELECT COUNT(*),COALESCE(SUM(is_deleted),0) FROM order_state').fetchone()
    return {'received_events':len(events),'identical_duplicates':len(events)-len(unique),
            'superseded_events_in_batch':len(unique)-len(latest),
            **{k:counters[k] for k in ('new_state_keys','updated_state_keys','applied_delete_keys','stale_or_replay_keys')},
            'state_keys':states[0],'active_orders':states[0]-states[1],'tombstones':states[1]}


def snapshot(conn):
    conn.row_factory=sqlite3.Row
    return [dict(row) for row in conn.execute('SELECT * FROM order_state ORDER BY order_id')]
