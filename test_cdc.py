import sqlite3
import tempfile
import unittest
from pathlib import Path
from cdc_engine import apply_batch, read_batch, snapshot
from run_local import run

ROOT=Path(__file__).resolve().parent
def batch(name): return read_batch(ROOT/name)

class Tests(unittest.TestCase):
    def setUp(self):
        self.conn=sqlite3.connect(':memory:')
    def tearDown(self):
        self.conn.close()
    def apply(self,name): return apply_batch(self.conn,batch(name))
    def state(self): return {r['order_id']:r for r in snapshot(self.conn)}
    def test_initial(self):
        a=self.apply('batch_01.csv')
        self.assertEqual((a['active_orders'],a['new_state_keys']),(4,4))
    def test_incremental(self):
        self.apply('batch_01.csv')
        a=self.apply('batch_02.csv')
        self.assertEqual((a['active_orders'],a['tombstones'],a['identical_duplicates'],a['superseded_events_in_batch']),(4,2,1,1))
        self.assertEqual(self.state()['O001']['amount_cents'],15000)
    def test_replay(self):
        self.apply('batch_01.csv')
        self.apply('batch_02.csv')
        before=self.state()
        a=self.apply('batch_02.csv')
        self.assertEqual(self.state(),before)
        self.assertEqual((a['new_state_keys'],a['updated_state_keys']),(0,0))
    def test_late_after_delete(self):
        for name in ['batch_01.csv','batch_02.csv','batch_03_late.csv']: self.apply(name)
        s=self.state()
        self.assertEqual((s['O002']['is_deleted'],s['O006']['is_deleted']),(1,1))
        self.assertEqual(s['O005']['amount_cents'],10000)
    def test_unknown_delete(self):
        apply_batch(self.conn,[('O001',10,'D',None,None)])
        self.assertEqual(self.state()['O001']['is_deleted'],1)
    def test_newer_recreation(self):
        apply_batch(self.conn,[('O001',10,'D',None,None)])
        apply_batch(self.conn,[('O001',11,'I','C001',200)])
        self.assertEqual(self.state()['O001']['is_deleted'],0)
    def test_conflict_atomic(self):
        self.apply('batch_01.csv');self.apply('batch_02.csv')
        before=self.state()
        with self.assertRaises(ValueError): self.apply('batch_conflict.csv')
        self.assertEqual(self.state(),before)
        self.assertNotIn('O008',self.state())
    def test_conflicting_source_events(self):
        with self.assertRaises(ValueError): apply_batch(self.conn,[('O001',1,'I','C001',200),('O001',1,'I','C001',300)])
    def test_malformed_input(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'bad.csv';p.write_text('order_id,seq,op,customer_id,amount_cents\nO001,-1,I,C001,1\n')
            with self.assertRaises(ValueError): read_batch(p)
    def test_empty_batch(self):
        a=apply_batch(self.conn,[])
        self.assertEqual(a['active_orders'],0)
    def test_full_cli_workflow(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)
            reports=run(p/'state.sqlite',[ROOT/n for n in ('batch_01.csv','batch_02.csv','batch_03_late.csv')],p/'output')
            self.assertEqual(reports[-1]['active_orders'],5)
            self.assertEqual(reports[-1]['tombstones'],2)
            self.assertTrue((p/'output/active_orders.csv').exists())

if __name__=='__main__': unittest.main()
