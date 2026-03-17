import threading
import time
import csv
import math
import getpass
import mysql.connector
import hashlib
from pathlib import Path
from dateutil import parser
from collections import defaultdict

# -------- CONFIG --------
TRANSACTION_CSV = "transactional_data.csv"
PRODUCT_CSV = "product_master_data.csv"
CUSTOMER_CSV = "customer_master_data.csv"

H_SLOTS = 10000          # hash slots
V_PART = 500             # disk partition size
BATCH_W = 5000           # how many tuples to ingest per cycle into H 
FACT_BATCH_SIZE = 1000   # batch insert size for fact table
SLEEP_WHEN_IDLE = 0.01   # small sleep when waiting

# --------- utils ----------
def safe_int(x, default=None):
    try:
        if x is None or str(x).strip()=="":
            return default
        return int(float(str(x).strip()))
    except:
        return default

def safe_str(x):
    return None if x is None else str(x).strip()

def safe_float(x, default=None):
    try:
        if x is None or str(x).strip()=="":
            return default
        s = str(x).strip().replace('$','').replace(',','')
        return float(s)
    except:
        return default

def slot_for_key(key):
    # stable mapping to H_SLOTS
    if key is None:
        return 0
    hv = int(hashlib.md5(key.encode('utf-8')).hexdigest()[:8], 16)
    return hv % H_SLOTS

# --------- Data structure: Doubly linked queue for O(1) random deletions ----------
class QueueNode:
    def __init__(self, key, stream_id, tuple_data):
        self.key = key
        self.sid = stream_id
        self.tuple = tuple_data
        self.prev = None
        self.next = None

class DoublyQueue:
    def __init__(self):
        self.head = None
        self.tail = None
    def enqueue(self, node):
        if not self.tail:
            self.head = self.tail = node
            return
        node.prev = self.tail
        self.tail.next = node
        self.tail = node
    def dequeue(self):
        if not self.head:
            return None
        n = self.head
        if n.next:
            self.head = n.next
            self.head.prev = None
        else:
            self.head = self.tail = None
        n.prev = n.next = None
        return n
    def remove(self, node):
        if node.prev:
            node.prev.next = node.next
        else:
            self.head = node.next
        if node.next:
            node.next.prev = node.prev
        else:
            self.tail = node.prev
        node.prev = node.next = None
    def front(self):
        return self.head

# --------- Load product master and partition R (PRODUCTS) ----------
def load_product_master_and_partition(path, vpart):
    rows = []
    with open(path, newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for r in reader:
            pid = safe_str(r.get('Product_ID') or r.get('product_id') or r.get('ProductId'))
            if not pid: 
                continue
            rows.append({
                'Product_ID': pid,
                'Product_Category': safe_str(r.get('Product_Category') or r.get('product_category')),
                'Price': safe_float(r.get('price$') or r.get('price')),
                'Store_ID': safe_int(r.get('storeID') or r.get('store_id')),
                'Supplier_ID': safe_int(r.get('supplierID') or r.get('supplier_id')),
                'Store_Name': safe_str(r.get('storeName')),
                'Supplier_Name': safe_str(r.get('supplierName'))
            })
    total = len(rows)
    if total == 0:
        raise RuntimeError("No products loaded from " + path)
    num_partitions = max(1, math.ceil(total / vpart))
    partitions = defaultdict(list)
    prod_to_part = {}
    for rec in rows:
        p = (hash(rec['Product_ID']) & 0x7fffffff) % num_partitions
        partitions[p].append(rec)
        prod_to_part[rec['Product_ID']] = p
    print(f"[PARTITION] Loaded {total} products -> {num_partitions} partitions (vP={vpart})")
    return partitions, prod_to_part, num_partitions

# --------- Load customer master into memory for enrichment (used inside HYBRIDJOIN) ----------
def load_customer_master(path):
    cust_index = {}
    with open(path, newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for r in reader:
            cid = safe_str(r.get('Customer_ID') or r.get('customer_id') or r.get('CustomerId'))
            if not cid:
                continue
            cust_index[cid] = {
                'Customer_ID': cid,
                'Gender': safe_str(r.get('Gender')),
                'Age_Group': safe_str(r.get('Age') or r.get('Age_Group')),
                'Occupation_ID': safe_int(r.get('Occupation')),
                'City_Category': safe_str(r.get('City_Category')),
                'Stay_In_Current_City_Years': safe_int(r.get('Stay_In_Current_City_Years')),
                'Marital_Status': safe_int(r.get('Marital_Status'))
            }
    print(f"[MASTER] Loaded {len(cust_index)} customer master rows into memory.")
    return cust_index

# --------- DB helpers: connect & ensure dims & batch insert ----------
def get_mysql_conn(host, user, pwd, database, port):
    return mysql.connector.connect(host=host, user=user, password=pwd, database=database, port=port)

# caches to avoid repeated DB queries / inserts
class DimCaches:
    def __init__(self):
        self.customers_upserted = set()
        self.products_upserted = set()
        self.stores_upserted = set()
        self.suppliers_upserted = set()

# ensure functions (use ON DUPLICATE KEY UPDATE to be safe)
def ensure_customer_with_master(conn, caches, customer_master_index, cust_id):
    if cust_id is None: 
        return
    key = str(cust_id)
    if key in caches.customers_upserted:
        return
    cur = conn.cursor()
    try:
        master = customer_master_index.get(key)
        if master:
            cur.execute("""
                INSERT INTO Dim_Customer (Customer_ID, Gender, Age_Group, Occupation_ID, City_Category, Stay_In_Current_City_Years, Marital_Status)
                VALUES (%s,%s,%s,%s,%s,%s,%s)
                ON DUPLICATE KEY UPDATE
                  Gender = COALESCE(VALUES(Gender), Gender),
                  Age_Group = COALESCE(VALUES(Age_Group), Age_Group),
                  Occupation_ID = COALESCE(VALUES(Occupation_ID), Occupation_ID),
                  City_Category = COALESCE(VALUES(City_Category), City_Category),
                  Stay_In_Current_City_Years = COALESCE(VALUES(Stay_In_Current_City_Years), Stay_In_Current_City_Years),
                  Marital_Status = COALESCE(VALUES(Marital_Status), Marital_Status)
            """, (safe_int(master['Customer_ID']), master['Gender'], master['Age_Group'],
                  master['Occupation_ID'], master['City_Category'], master['Stay_In_Current_City_Years'],
                  master['Marital_Status']))
            conn.commit()
            caches.customers_upserted.add(key)
            return
        # fallback: ensure minimal row exists
        cur.execute("SELECT Customer_ID FROM Dim_Customer WHERE Customer_ID=%s", (key,))
        if cur.fetchone():
            caches.customers_upserted.add(key)
            return
        cur.execute("INSERT INTO Dim_Customer (Customer_ID) VALUES (%s)", (key,))
        conn.commit()
        caches.customers_upserted.add(key)
    except Exception as e:
        print("[ERROR][ensure_customer]:", e)
        try: conn.rollback()
        except: pass
    finally:
        cur.close()

def ensure_store(conn, caches, store_id, store_name):
    if store_id is None:
        return
    if store_id in caches.stores_upserted:
        return
    cur = conn.cursor()
    try:
        cur.execute("SELECT Store_ID FROM Dim_Store WHERE Store_ID=%s", (store_id,))
        if cur.fetchone():
            caches.stores_upserted.add(store_id)
            return
        cur.execute("INSERT INTO Dim_Store (Store_ID, Store_Name) VALUES (%s,%s)", (store_id, store_name))
        conn.commit()
        caches.stores_upserted.add(store_id)
    except Exception as e:
        print("[ERROR][ensure_store]:", e)
        try: conn.rollback()
        except: pass
    finally:
        cur.close()

def ensure_supplier(conn, caches, sup_id, sup_name):
    if sup_id is None:
        return
    if sup_id in caches.suppliers_upserted:
        return
    cur = conn.cursor()
    try:
        cur.execute("SELECT Supplier_ID FROM Dim_Supplier WHERE Supplier_ID=%s", (sup_id,))
        if cur.fetchone():
            caches.suppliers_upserted.add(sup_id)
            return
        cur.execute("INSERT INTO Dim_Supplier (Supplier_ID, Supplier_Name) VALUES (%s,%s)", (sup_id, sup_name))
        conn.commit()
        caches.suppliers_upserted.add(sup_id)
    except Exception as e:
        print("[ERROR][ensure_supplier]:", e)
        try: conn.rollback()
        except: pass
    finally:
        cur.close()

def ensure_product(conn, caches, prod_rec):
    pid = prod_rec['Product_ID']
    if pid in caches.products_upserted:
        return
    cur = conn.cursor()
    try:
        cur.execute("SELECT Product_ID FROM Dim_Product WHERE Product_ID=%s", (pid,))
        if cur.fetchone():
            caches.products_upserted.add(pid)
            return
        # ensure store & supplier first
        ensure_store(conn, caches, prod_rec['Store_ID'], prod_rec.get('Store_Name'))
        ensure_supplier(conn, caches, prod_rec['Supplier_ID'], prod_rec.get('Supplier_Name'))
        cur.execute("""
            INSERT INTO Dim_Product (Product_ID, Product_Category, Price, Store_ID, Supplier_ID)
            VALUES (%s,%s,%s,%s,%s)
        """, (pid, prod_rec.get('Product_Category'), prod_rec.get('Price'), prod_rec.get('Store_ID'), prod_rec.get('Supplier_ID')))
        conn.commit()
        caches.products_upserted.add(pid)
    except Exception as e:
        print("[ERROR][ensure_product]:", e)
        try: conn.rollback()
        except: pass
    finally:
        cur.close()

def ensure_date(conn, date_str):
    """Return Date_ID for a YYYY-MM-DD string, insert if missing."""
    if not date_str:
        return None
    cur = conn.cursor()
    try:
        cur.execute("SELECT Date_ID FROM Dim_Date WHERE Full_Date=%s", (date_str,))
        r = cur.fetchone()
        if r:
            return r[0]
        d = parser.parse(date_str).date()
        quarter = (d.month - 1)//3 + 1
        ww = "Weekend" if d.weekday() >= 5 else "Weekday"
        cur.execute("""INSERT INTO Dim_Date (Full_Date, Day, Month, Month_Name, Quarter, Year, Weekday_Weekend)
                       VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                    (date_str, d.day, d.month, d.strftime("%B"), quarter, d.year, ww))
        conn.commit()
        cur.execute("SELECT LAST_INSERT_ID()")
        new_id = cur.fetchone()[0]
        return new_id
    except Exception as e:
        print("[ERROR][ensure_date]:", e)
        try: conn.rollback()
        except: pass
        return None
    finally:
        cur.close()

# ---------- HYBRIDJOIN MAIN CLASS ----------
class HybridJoin:
    def __init__(self, db_params):
        self.db_params = db_params
        # load product partitions (R)
        self.disk_partitions, self.prod_to_part, self.num_parts = load_product_master_and_partition(PRODUCT_CSV, V_PART)
        # load customer master into memory for enrichment
        self.customer_master_index = load_customer_master(CUSTOMER_CSV)
        # stream buffer (producer pushes tuples here)
        self.stream_buffer = []
        self.stream_lock = threading.Lock()
        self.stream_done = False
        # hash table: slot_index -> list of QueueNode
        self.hash_table = defaultdict(list)
        # doubly-linked queue of keys (oldest at head)
        self.key_queue = DoublyQueue()
        self.key_set = set()
        # counters and locks
        self.h_lock = threading.Lock()    # protect hash_table + key_queue operations
        self.sid_counter = 0
        self.sid_lock = threading.Lock()
        # dims cache
        self.caches = DimCaches()
        # DB connection for inserts
        self.conn = None
        # fact insert buffer
        self.fact_buffer = []
        self.fact_lock = threading.Lock()

    # producer: reads CSV and fills stream buffer (fast, no sleep)
    def producer(self):
        print("[Producer] start reading transactions...")
        with open(TRANSACTION_CSV, newline='', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for r in reader:
                # normalize common field names
                orderid = safe_int(r.get('orderID') or r.get('OrderId') or r.get('Order_ID'))
                cid = safe_str(r.get('Customer_ID') or r.get('CustomerId') or r.get('customer_id'))
                pid = safe_str(r.get('Product_ID') or r.get('ProductId') or r.get('product_id'))
                qty = safe_int(r.get('quantity') or r.get('Quantity') or 0, default=0) if False else safe_int(r.get('quantity') or r.get('Quantity') or 0)
                # qty cleanup
                if qty is None:
                    qty = 0
                date_raw = r.get('date') or r.get('Date') or None
                date_str = None
                if date_raw:
                    try:
                        date_str = parser.parse(date_raw).date().strftime("%Y-%m-%d")
                    except:
                        date_str = None
                tup = {
                    'OrderID': orderid,
                    'Customer_ID': cid,
                    'Product_ID': pid,
                    'Quantity': qty,
                    'Date': date_str
                }
                # push to stream buffer (append protected by lock)
                with self.stream_lock:
                    self.stream_buffer.append(tup)
        self.stream_done = True
        print("[Producer] Finished loading stream. Total tuples:", len(self.stream_buffer))

    def connect_db(self):
        self.conn = get_mysql_conn(self.db_params['host'], self.db_params['user'], self.db_params['password'], self.db_params['database'], self.db_params['port'])
        # Increase timeout/sock if needed
        print("[DB] Connected for inserts.")

    # returns partition id for a product id
    def get_partition_for_product(self, product_id):
        return self.prod_to_part.get(product_id)

    # consumer / hybridjoin core
    def consumer(self):
        print("[Consumer] HYBRIDJOIN started.")
        self.connect_db()

        # pointers and state
        w_available = H_SLOTS

        while True:
            # Stage A: Load up to min(w_available, BATCH_W) tuples from stream buffer into hash table
            to_load = min(w_available, BATCH_W)
            loaded = 0
            # pop from stream buffer quickly
            while loaded < to_load:
                with self.stream_lock:
                    if not self.stream_buffer:
                        break
                    tup = self.stream_buffer.pop(0)  # FIFO from front
                with self.sid_lock:
                    sid = self.sid_counter
                    self.sid_counter += 1
                key = tup['Product_ID']   # **Important: join key is Product_ID**
                node = QueueNode(key, sid, tup)
                slot = slot_for_key(key if key else "0")
                with self.h_lock:
                    self.hash_table[slot].append(node)
                    if key not in self.key_set:
                        self.key_queue.enqueue(node)
                        self.key_set.add(key)
                loaded += 1
            if loaded:
                w_available -= loaded
                # print progress occasionally
                print(f"[Consumer] Loaded {loaded} tuples into H. w_available={w_available}")

            # Stage B: If no keys and stream done -> flush remaining facts and break
            with self.h_lock:
                has_keys = (self.key_queue.front() is not None)
            if not has_keys:
                if self.stream_done:
                    # insert any buffered facts
                    self.flush_fact_buffer()
                    print("[Consumer] No more keys and stream done -> exiting.")
                    break
                # otherwise wait a bit for producer
                time.sleep(SLEEP_WHEN_IDLE)
                continue

            # Stage C: take oldest key from queue front and load product partition
            front_node = self.key_queue.front()
            if front_node is None:
                time.sleep(SLEEP_WHEN_IDLE)
                continue
            oldest_key = front_node.key
            pid = self.get_partition_for_product(oldest_key)
            if pid is None:
                # product not in master: remove all tuples for this key -> insert minimal facts
                with self.h_lock:
                    # remove all nodes for key from hash_table
                    nodes_to_output = []
                    for sl, node_list in list(self.hash_table.items()):
                        remove_list = [n for n in node_list if n.key == oldest_key]
                        for n in remove_list:
                            node_list.remove(n)
                            nodes_to_output.append(n)
                    # remove key from queue & set
                    try:
                        self.key_queue.remove(front_node)
                    except:
                        pass
                    if oldest_key in self.key_set:
                        self.key_set.remove(oldest_key)
                # prepare facts for nodes_to_output
                facts = []
                for n in nodes_to_output:
                    tup = n.tuple
                    # ensure customer minimal row / with master attributes if available
                    ensure_customer_with_master(self.conn, self.caches, self.customer_master_index, tup['Customer_ID'])
                    date_id = ensure_date(self.conn, tup['Date']) if tup.get('Date') else None
                    facts.append( (tup['OrderID'], safe_int(tup['Customer_ID']), tup['Product_ID'], None, None, date_id, tup['Quantity'], None) )
                # batch insert
                if facts:
                    self.batch_insert_facts(facts)
                    with self.h_lock:
                        w_available += len(facts)  # free slots
                continue

            # Load partition into memory (already loaded in self.disk_partitions)
            partition = self.disk_partitions[pid]
            # Build product lookup map for this partition
            prod_map = {p['Product_ID']: p for p in partition}

            # Stage D: probe hash_table for all keys that map to this partition
            # collect keys that belong to this partition (scan queue, but limit how many to process)
            keys_to_process = []
            with self.h_lock:
                node_iter = self.key_queue.front()
                # traverse queue and collect keys in this partition (stopping after some number to avoid starvation)
                k = node_iter
                count_collected = 0
                while k and count_collected < 200:
                    if self.get_partition_for_product(k.key) == pid:
                        if k.key not in keys_to_process:
                            keys_to_process.append(k.key)
                            count_collected += 1
                    k = k.next

            facts_to_insert = []
            total_matches = 0

            # For each key, process its stream tuples
            for key in keys_to_process:
                slot = slot_for_key(key)
                with self.h_lock:
                    # copy list to avoid concurrency issues
                    nodes = list(self.hash_table.get(slot, []))
                # iterate and find nodes matching this key
                nodes_for_key = [n for n in nodes if n.key == key]
                if not nodes_for_key:
                    # cleanup key if no nodes present
                    with self.h_lock:
                        try:
                            # find representative node in queue to remove
                            front_candidate = self.key_queue.front()
                            if front_candidate and front_candidate.key == key:
                                self.key_queue.dequeue()
                                self.key_set.discard(key)
                        except:
                            pass
                    continue

                prod_rec = prod_map.get(key)
                # for each stream node of this key, produce fact if product exists
                for n in nodes_for_key:
                    tup = n.tuple
                    # Enrichment phase: ensure dims
                    ensure_customer_with_master(self.conn, self.caches, self.customer_master_index, tup['Customer_ID'])
                    if prod_rec:
                        ensure_product(self.conn, self.caches, prod_rec)
                    # compute revenue
                    unit_price = prod_rec.get('Price') if prod_rec else None
                    qty = tup.get('Quantity') or 0
                    revenue = (unit_price * qty) if (unit_price is not None) else None
                    date_id = ensure_date(self.conn, tup['Date']) if tup.get('Date') else None
                    facts_to_insert.append( (tup['OrderID'], safe_int(tup['Customer_ID']), tup['Product_ID'],
                                              prod_rec.get('Store_ID') if prod_rec else None,
                                              prod_rec.get('Supplier_ID') if prod_rec else None,
                                              date_id, qty, revenue) )
                    total_matches += 1

                # AFTER producing facts for these nodes, remove them from hash_table and queue
                with self.h_lock:
                    # remove nodes for this key from hash_table slot lists
                    for n in nodes_for_key:
                        try:
                            self.hash_table[slot].remove(n)
                        except ValueError:
                            pass
                    # remove any queue nodes with this key (scan limited)
                    # We'll walk from head and remove nodes with matching key (safe O(n) in small windows)
                    qnode = self.key_queue.front()
                    while qnode:
                        nxt = qnode.next
                        if qnode.key == key:
                            try:
                                self.key_queue.remove(qnode)
                            except:
                                pass
                        qnode = nxt
                    self.key_set.discard(key)
                    # free w slots equal to len(nodes_for_key)
                    w_available += len(nodes_for_key)

            # batch insert produced facts
            if facts_to_insert:
                self.batch_insert_facts(facts_to_insert)
                print(f"[Consumer] Processed partition {pid}: produced {len(facts_to_insert)} facts (matches {total_matches})")

            # yield CPU briefly
            time.sleep(0.001)

        # final flush
        self.flush_fact_buffer()
        print("[Consumer] HYBRIDJOIN finished.")

    # batch insert helper
    def batch_insert_facts(self, fact_tuples):
        with self.fact_lock:
            self.fact_buffer.extend(fact_tuples)
            # if buffer large enough, flush in batches
            while len(self.fact_buffer) >= FACT_BATCH_SIZE:
                to_write = self.fact_buffer[:FACT_BATCH_SIZE]
                self._write_fact_batch(to_write)
                self.fact_buffer = self.fact_buffer[FACT_BATCH_SIZE:]

    def _write_fact_batch(self, tuples_batch):
        cur = self.conn.cursor()
        try:
            sql = """INSERT INTO Fact_Sales (OrderID, Customer_ID, Product_ID, Store_ID, Supplier_ID, Date_ID, Quantity, Revenue)
                     VALUES (%s,%s,%s,%s,%s,%s,%s,%s)"""
            cur.executemany(sql, tuples_batch)
            self.conn.commit()
            print(f"[DB] Inserted batch of {len(tuples_batch)} facts.")
        except Exception as e:
            print("[ERROR][fact_batch_insert]:", e)
            try: self.conn.rollback()
            except: pass
        finally:
            cur.close()

    def flush_fact_buffer(self):
        with self.fact_lock:
            if not self.fact_buffer:
                return
            try:
                self._write_fact_batch(self.fact_buffer)
            finally:
                self.fact_buffer = []

    # run both threads
    def run(self):
        t_prod = threading.Thread(target=self.producer, name="Producer", daemon=True)
        t_cons = threading.Thread(target=self.consumer, name="Consumer")
        t_prod.start()
        t_cons.start()
        t_cons.join()
        print("[Main] HybridJoin run completed.")

# -------- main function ----------
def main():
    print("=== HYBRIDJOIN (product-partitioned) ===")
    host = input("MySQL host (default localhost): ").strip() or "localhost"
    user = input("MySQL user (default root): ").strip() or "root"
    pwd = getpass.getpass("MySQL password (blank allowed): ")
    db = input("Database name (default walmartdw): ").strip() or "walmartdw"
    port = input("MySQL port (default 3306): ").strip() or "3306"
    db_params = {'host': host, 'user': user, 'password': pwd, 'database': db, 'port': int(port)}
    # quick file checks
    for p in (TRANSACTION_CSV, PRODUCT_CSV, CUSTOMER_CSV):
        if not Path(p).exists():
            print("ERROR: missing file:", p)
            return
    hj = HybridJoin(db_params)
    hj.run()

if __name__ == "__main__":
    main()
