"""Transactional outbox and idempotent consumer; local demonstration only."""
from __future__ import annotations
import argparse
from contextlib import closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import uuid

QUEUE="eventflow.orders.v1"

def connect(db):
    connection=sqlite3.connect(db,timeout=5)
    connection.row_factory=sqlite3.Row
    connection.execute("PRAGMA foreign_keys=ON")
    return connection

def init(db):
    with closing(connect(db)) as c, c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS orders(id TEXT PRIMARY KEY, product TEXT NOT NULL, quantity INTEGER NOT NULL CHECK(quantity>0));
        CREATE TABLE IF NOT EXISTS outbox(id TEXT PRIMARY KEY, payload TEXT NOT NULL, published_at TEXT);
        CREATE TABLE IF NOT EXISTS inbox(id TEXT PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS inventory_projection(product TEXT PRIMARY KEY, units_ordered INTEGER NOT NULL);
        """)

def create_order(db,product,quantity,event_id=None):
    if not isinstance(product,str) or not 1<=len(product.strip())<=100 or type(quantity) is not int or not 1<=quantity<=10000:
        raise ValueError("Invalid product or quantity")
    order_id=str(uuid.uuid4())
    ident=event_id or str(uuid.uuid4())
    body={"id":ident,"type":"order.created.v1","orderId":order_id,"product":product.strip(),"quantity":quantity}
    with closing(connect(db)) as c,c:
        # Entity and integration event commit together.
        c.execute("INSERT INTO orders VALUES(?,?,?)",(order_id,body["product"],quantity))
        c.execute("INSERT INTO outbox(id,payload) VALUES(?,?)",(ident,json.dumps(body,separators=(",",":"))))
    return body

def relay(db,publish,limit=100):
    if type(limit) is not int or not 1<=limit<=1000:raise ValueError("Invalid limit")
    with closing(connect(db)) as c:
        rows=c.execute("SELECT id,payload FROM outbox WHERE published_at IS NULL ORDER BY rowid LIMIT ?",(limit,)).fetchall()
    count=0
    for row in rows:
        # Only mark after broker confirmation. A crash here can cause duplication.
        publish(row["payload"])
        with closing(connect(db)) as c,c:
            c.execute("UPDATE outbox SET published_at=? WHERE id=? AND published_at IS NULL",(datetime.now(timezone.utc).isoformat(),row["id"]))
        count+=1
    return count

def validate_event(body):
    if not isinstance(body,dict) or body.get("type")!="order.created.v1":
        raise ValueError("Unsupported event type")
    for field in ("id","orderId"):
        if not isinstance(body.get(field),str):raise ValueError("Missing event identifier")
        try: uuid.UUID(body[field])
        except ValueError as exc: raise ValueError("Invalid event identifier") from exc
    product,qty=body.get("product"),body.get("quantity")
    if not isinstance(product,str) or not 1<=len(product.strip())<=100 or type(qty) is not int or not 1<=qty<=10000:raise ValueError("Invalid event payload")
    return body

def consume(db,payload):
    if len(payload)>16384:raise ValueError("Event exceeds size limit")
    body=validate_event(json.loads(payload))
    with closing(connect(db)) as c,c:
        result=c.execute("INSERT OR IGNORE INTO inbox(id) VALUES(?)",(body["id"],))
        if not result.rowcount:return False
        c.execute("""INSERT INTO inventory_projection(product,units_ordered) VALUES(?,?)
        ON CONFLICT(product) DO UPDATE SET units_ordered=units_ordered+excluded.units_ordered""",(body["product"],body["quantity"]))
    return True

def projection(db):
    with closing(connect(db)) as c:
        return [dict(r) for r in c.execute("SELECT product,units_ordered FROM inventory_projection ORDER BY product")]

class Rabbit:
    def __init__(self,url):
        import pika
        self.pika=pika
        self.connection=pika.BlockingConnection(pika.URLParameters(url))
        self.channel=self.connection.channel()
        self.channel.queue_declare(queue=QUEUE,durable=True)
        self.channel.confirm_delivery()
    def publish(self,payload):
        self.channel.basic_publish(exchange="",routing_key=QUEUE,body=payload,
            properties=self.pika.BasicProperties(content_type="application/json",delivery_mode=2),mandatory=True)
    def read_one(self,db):
        method,_,data=self.channel.basic_get(queue=QUEUE,auto_ack=False)
        if method is None:return False
        try:consume(db,data)
        except (ValueError,UnicodeError):
            self.channel.basic_nack(method.delivery_tag,requeue=False)
        except Exception:
            self.channel.basic_nack(method.delivery_tag,requeue=True)
            raise
        else:self.channel.basic_ack(method.delivery_tag)
        return True
    def close(self):self.connection.close()

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db",type=Path,default=Path("eventflow.sqlite3"))
    sub=parser.add_subparsers(dest="action",required=True)
    order=sub.add_parser("order");order.add_argument("product");order.add_argument("quantity",type=int)
    sub.add_parser("relay");sub.add_parser("consume");sub.add_parser("projection")
    a=parser.parse_args()
    init(a.db)
    if a.action=="order":print(json.dumps(create_order(a.db,a.product,a.quantity),indent=2))
    elif a.action=="projection":print(json.dumps(projection(a.db),indent=2))
    else:
        url=os.environ.get("EVENTFLOW_AMQP_URL")
        if not url:parser.error("Set EVENTFLOW_AMQP_URL for a disposable broker")
        broker=Rabbit(url)
        try:
            if a.action=="relay":print("Published:",relay(a.db,broker.publish))
            else:
                count=0
                while count<100 and broker.read_one(a.db):count+=1
                print("Deliveries processed:",count)
        finally:broker.close()
if __name__=="__main__":main()
