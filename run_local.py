"""Apply one or more CSV change batches to a persistent local SQLite database."""
import argparse
import csv
import json
from pathlib import Path
import sqlite3
from cdc_engine import read_batch, apply_batch, snapshot


def run(db, batches, output):
    target=Path(output)
    input_paths={Path(p).resolve() for p in batches}
    destinations={Path(db).resolve(),(target/'state.json').resolve(),(target/'active_orders.csv').resolve(),(target/'audit.json').resolve()}
    if input_paths & destinations or len(destinations)!=4:
        raise ValueError('Paths must be distinct')
    reports=[]
    with sqlite3.connect(db) as conn:
        for path in batches:
            report=apply_batch(conn,read_batch(path))
            reports.append({'batch':Path(path).name,**report})
        rows=snapshot(conn)
    conn.close()
    target.mkdir(parents=True,exist_ok=True)
    (target/'state.json').write_text(json.dumps(rows,indent=2)+'\n')
    (target/'audit.json').write_text(json.dumps(reports,indent=2)+'\n')
    with (target/'active_orders.csv').open('w',newline='',encoding='utf-8') as f:
        writer=csv.DictWriter(f,fieldnames=['order_id','customer_id','amount_cents','last_seq'])
        writer.writeheader()
        for row in rows:
            if not row['is_deleted']:
                writer.writerow({key:row[key] for key in writer.fieldnames})
    return reports


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--db',default='cdc_demo.sqlite')
    p.add_argument('--output',default='output')
    p.add_argument('batches',nargs='+')
    a=p.parse_args()
    print(json.dumps(run(a.db,a.batches,a.output),indent=2))
