from pathlib import Path
from tempfile import TemporaryDirectory
import json
import os
import sqlite3
import unittest
from eventflow import init,create_order,relay,consume,projection,Rabbit

class OutboxTests(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db=Path(self.tmp.name)/"test.sqlite"
        init(self.db)
    def test_atomic_outbox_insert(self):
        event=create_order(self.db,"Keyboard",2)
        with self.assertRaises(sqlite3.IntegrityError):create_order(self.db,"Mouse",1,event["id"])
        with sqlite3.connect(self.db) as c:
            self.assertEqual(c.execute("SELECT count(*) FROM orders").fetchone()[0],1)
            self.assertEqual(c.execute("SELECT count(*) FROM outbox").fetchone()[0],1)
    def test_publish_failure_keeps_pending(self):
        create_order(self.db,"Keyboard",3)
        def fail(_):raise RuntimeError("offline")
        with self.assertRaises(RuntimeError):relay(self.db,fail)
        delivered=[]
        self.assertEqual(relay(self.db,delivered.append),1)
        self.assertEqual(relay(self.db,delivered.append),0)
        self.assertEqual(len(delivered),1)
    def test_duplicate_delivery_has_one_effect(self):
        body=json.dumps(create_order(self.db,"Keyboard",4))
        self.assertTrue(consume(self.db,body))
        self.assertFalse(consume(self.db,body))
        self.assertEqual(projection(self.db),[{"product":"Keyboard","units_ordered":4}])
    def test_invalid_event_identifiers(self):
        with self.assertRaises(ValueError):consume(self.db,'{"type":"order.created.v1","id":"bad"}')
        self.assertEqual(projection(self.db),[])
    @unittest.skipUnless(os.getenv("EVENTFLOW_AMQP_URL"),"RabbitMQ fixture not configured")
    def test_real_confirmed_delivery_and_duplicate(self):
        event=create_order(self.db,"Synthetic mouse",3)
        broker=Rabbit(os.environ["EVENTFLOW_AMQP_URL"])
        self.addCleanup(broker.close)
        self.assertEqual(relay(self.db,broker.publish),1)
        broker.publish(json.dumps(event))
        self.assertTrue(broker.read_one(self.db))
        self.assertTrue(broker.read_one(self.db))
        self.assertFalse(broker.read_one(self.db))
        self.assertEqual(projection(self.db),[{"product":"Synthetic mouse","units_ordered":3}])
