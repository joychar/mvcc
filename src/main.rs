use lazy_static::lazy_static;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};

pub type KVEngine = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

static VERSION: AtomicU64 = AtomicU64::new(1);

fn acquire_next_version() -> u64 {
    let version = VERSION.fetch_add(1, Ordering::SeqCst);
    version
}

lazy_static! {
    static ref ACTIVE_TXN: Arc<Mutex<HashMap<u64, Vec<Vec<u8>>>>> =
        Arc::new(Mutex::new(HashMap::new()));
}

pub struct MVCC {
    kv: Arc<Mutex<KVEngine>>,
}

impl MVCC {
    pub fn new(kv: KVEngine) -> Self {
        Self {
            kv: Arc::new(Mutex::new(kv)),
        }
    }

    pub fn begin_transaction(&self) -> Transaction {
        Transaction::begin(self.kv.clone())
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Key {
    raw_key: Vec<u8>,
    version: u64,
}

impl Key {
    fn encode(&self) -> Vec<u8> {
        bincode::serialize(self).unwrap()
    }
}

fn decode_key(b: &Vec<u8>) -> Key {
    bincode::deserialize(&b).unwrap()
}

pub struct Transaction {
    kv: Arc<Mutex<KVEngine>>,
    version: u64,
    active_xid: HashSet<u64>,
}

impl Transaction {
    pub fn begin(kv: Arc<Mutex<KVEngine>>) -> Self {
        let version = acquire_next_version();
        let mut active_txn = ACTIVE_TXN.lock().unwrap();
        let active_xid = active_txn.keys().cloned().collect();
        active_txn.insert(version, vec![]);
        Self {
            kv,
            version,
            active_xid,
        }
    }

    pub fn set(&self, key: &[u8], value: Vec<u8>) {
        self.write(key, Some(value))
    }

    pub fn delete(&self, key: &[u8]) {
        self.write(key, None)
    }

    fn write(&self, key: &[u8], value: Option<Vec<u8>>) {
        let mut kvengine = self.kv.lock().unwrap();
        for (enc_key, _) in kvengine.iter().rev() {
            let key_version = decode_key(enc_key);
            if key_version.raw_key.eq(key) {
                if !self.is_visible(key_version.version) {
                    panic!("serialization error, try again");
                }
                break;
            }
        }

        let mut active_txn = ACTIVE_TXN.lock().unwrap();
        active_txn
            .entry(self.version)
            .and_modify(|keys| keys.push(key.to_vec()))
            .or_insert_with(|| vec![key.to_vec()]);

        let enc_key = Key {
            raw_key: key.to_vec(),
            version: self.version,
        };
        kvengine.insert(enc_key.encode(), value);
    }

    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        let kvengine = self.kv.lock().unwrap();
        for (k, v) in kvengine.iter().rev() {
            let key_version = decode_key(k);
            if key_version.raw_key.eq(key) && self.is_visible(key_version.version) {
                return v.clone();
            }
        }
        None
    }

    fn print_all(&self) {
        let mut records = BTreeMap::new();
        let kvengine = self.kv.lock().unwrap();
        for (k, v) in kvengine.iter() {
            let key_version = decode_key(k);
            if self.is_visible(key_version.version) {
                records.insert(key_version.raw_key.to_vec(), v.clone());
            }
        }

        print!("tx{}: ", &self.version - 1);
        for (k, v) in records.iter() {
            if let Some(value) = v {
                print!(
                    "{}={} ",
                    String::from_utf8_lossy(k), // 吧k换成string（有损）
                    String::from_utf8_lossy(value), // 吧value换成string（有损）
                )
            }
        }
        println!("");
    }

    pub fn commit(&self) {
        let mut active_txn = ACTIVE_TXN.lock().unwrap();
        active_txn.remove(&self.version);
    }

    pub fn rollback(&self) {
        let mut active_txn = ACTIVE_TXN.lock().unwrap();
        if let Some(keys) = active_txn.get(&self.version) {
            let mut kvengine = self.kv.lock().unwrap();
            for k in keys {
                let enc_key = Key {
                    raw_key: k.to_vec(),
                    version: self.version,
                };
                let res = kvengine.remove(&enc_key.encode());
            }
        }
        active_txn.remove(&self.version);
    }

    fn is_visible(&self, version: u64) -> bool {
        if self.active_xid.contains(&version) {
            return false;
        }
        version <= self.version
    }
}

fn main() {
    let eng = KVEngine::new();
    let mvcc = MVCC::new(eng);
    // Insert a few records first
    let tx0 = mvcc.begin_transaction();
    tx0.set(b"a", b"a1".to_vec());
    tx0.set(b"b", b"b1".to_vec());
    tx0.set(b"c", b"c1".to_vec());
    tx0.set(b"d", b"d1".to_vec());
    tx0.set(b"e", b"e1".to_vec());
    tx0.commit();
    tx0.print_all();

    // Begin a transaction
    let tx1 = mvcc.begin_transaction();
    // Change a to a2, e to e2
    tx1.set(b"a", b"a2".to_vec());
    tx1.set(b"e", b"e2".to_vec());
    // Time
    //  1  a2              e2
    //  0  a1  b1  c1  d1  e1
    //     a   b   c   d   e   Keys

    // Although t1 hasn't committed yet, it can see its own changes
    tx1.print_all(); // a=a2 b=b1 c=c1 d=d1 e=e2

    // Begin a new transaction
    let tx2 = mvcc.begin_transaction();
    // Delete b
    tx2.delete(b"b"); // tx1 根本没碰过 b，b最新更改者是tx0，而tx0commit了，不在活动列表中

    // Time
    //  2      X
    //  1  a2              e2
    //  0  a1  b1  c1  d1  e1
    //     a   b   c   d   e   Keys

    // At this point T1 hasn't committed, so T2 sees
    tx2.print_all(); // a=a1 c=c1 d=d1 e=e1
                     // Commit T1
    tx1.commit();
    // T2 still can't see T1's commit, because when T2 started, T2 hadn't committed yet (repeatable read)
    tx2.print_all(); // a=a1 c=c1 d=d1 e=e1

    // Begin another new transaction
    let tx3 = mvcc.begin_transaction();
    // Time
    //  3
    //  2      X               uncommitted
    //  1  a2              e2  committed
    //  0  a1  b1  c1  d1  e1
    //     a   b   c   d   e   Keys
    // T3 can see T1's commit, but not T2's commit
    tx3.print_all(); // a=a2 b=b1 c=c1 d=d1 e=e2

    // T3 writes new data
    tx3.set(b"f", b"f1".to_vec());
    tx3.print_all();
    // T2 writes the same data, which will conflict
    tx2.set(b"f", b"f1".to_vec());
    // 故意panic
    // 不是黑名单，tx3vertion=4 不在tx2的黑名单
    // 但是tx2vertion=3， version <= self.version, 4<3不成立 返回假 导致：
    /*
    if !self.is_visible(key_version.version) {
        // 在名单内或者版本在之后panic
        panic!("serialization error, try again.");
    }
    panic
    */

    // tx1commit后即使活动列表没有了
    // 但是tx2黑名单还是有tx1
    // 所以更改的数据最新的更改者如果是tx1还是会panic

    /*
    KVEngine 的 key 里藏着版本号 → Vec<u8> 是"不透明字节"，语义在编码里
    ACTIVE_TXN = 活跃事务花名册（谁活着 + 改过哪些 key）
    active_xid = 开工时冻结的黑名单 → 可重复读的来源
    is_visible 两个条件：不在黑名单 且 版本不比我新
    冲突只在 write 里发生；不同 key 不冲突；同 key 且最新版本我看不见 → panic
    读永远不 panic，只跳过
     */
}
