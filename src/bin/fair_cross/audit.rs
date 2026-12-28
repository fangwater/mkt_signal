//! 每个策略线程一个 SPSC 生产者。文件和文本编码只在消费者执行。
//! 原始 key 与快照同槽发布；缺失、队满或写失败不能产生有效的完成标记。
use anyhow::{ensure, Context, Result};
use fair_cross::{
    cross_section::{Adjustment, UsFeatures},
    decision::{Evidence, Key, REASONS},
    Inputs, Prediction, Reference, Spot, Top, COLUMNS,
};
use serde::Serialize;
use std::{
    fs::{self, File},
    io::{BufWriter, Write},
    path::PathBuf,
    thread,
    time::Duration,
};

#[derive(Clone, Copy)]
pub struct Identity {
    pub run: u64,
    pub revision: u32,
    pub policy: fair_cross::decision::Policy,
}

#[derive(Clone, Copy, Serialize)]
pub struct Drivers {
    pub mid: f64,
    pub terms_bp: [f64; 14],
    pub basis_bp: f64,
    pub shared_bp: f64,
    pub spot_bp: f64,
    pub us_bp: f64,
}
#[derive(Clone, Copy, Serialize)]
pub struct Model {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub discovery: Option<fair_cross::discovery::Snapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shared: Option<fair_cross::shared::SharedPrice>,
    pub previous_drivers: Option<Drivers>,
    pub status: &'static str,
    pub bn: Top,
    pub local: Option<Top>,
    pub inputs: Option<Inputs>,
    pub prediction: Option<Prediction>,
    // 未限幅的各列贡献。合计裁剪后才等于 online_bp。
    pub terms_bp: Option<[f64; 14]>,
    pub coefficients: Option<[f64; 14]>,
    pub basis_bp: Option<f64>,
    pub base_fair: Option<f64>,
    pub spot: Option<Spot>,
    pub us: Option<UsFeatures>,
    pub us_model: Option<Adjustment>,
    pub decision_fair: Option<Reference>,
}
#[derive(Clone, Copy, Serialize)]
pub struct Paper {
    pub event: u64,
    pub priced: bool,
    pub remaining: i64,
    pub net: i64,
    pub budget: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sizing: Option<fair_cross::sizing::Decision>,
    pub books: [[f64; 3]; 3], // Bitget, Gate, Binance，依次 bid / ask / fair
}
#[derive(Clone, Copy, Serialize)]
pub struct Snapshot {
    #[serde(flatten)]
    pub evidence: Evidence,
    pub model: Option<Model>,
    pub paper: Option<Paper>,
}
pub struct Journal {
    pub id: Identity,
    pub seq: u64,
    tx: rtrb::Producer<Snapshot>,
    writer: thread::JoinHandle<Result<u64>>,
    path: PathBuf,
    paper: bool,
}
fn drain(mut rx: rtrb::Consumer<Snapshot>, file: File, bin: File) -> Result<u64> {
    let (mut out, mut keys) = (
        BufWriter::with_capacity(262144, file),
        BufWriter::with_capacity(65536, bin),
    );
    let mut written = 0;
    loop {
        let e = match rx.pop() {
            Ok(e) => e,
            Err(_) if rx.is_abandoned() && rx.is_empty() => break,
            Err(_) => {
                thread::sleep(Duration::from_micros(100));
                continue;
            }
        };
        let key = e.evidence.key;
        let bytes = key.encode();
        ensure!(
            key.decision == written + 1 && Key::decode(&bytes) == Some(key),
            "invalid decision key"
        );
        keys.write_all(&bytes)?;
        let reasons: Vec<_> = REASONS
            .iter()
            .filter(|x| key.reasons & x.bit() != 0)
            .collect();
        #[derive(Serialize)]
        struct Row<'a> {
            from_key: String,
            price_checks: u32,
            causes: Vec<&'a fair_cross::decision::Reason>,
            #[serde(flatten)]
            event: &'a Snapshot,
        }
        serde_json::to_writer(
            &mut out,
            &Row {
                from_key: token(key),
                price_checks: key.role.price_checks(),
                causes: reasons,
                event: &e,
            },
        )?;
        out.write_all(b"\n")?;
        written += 1;
    }
    keys.flush()?;
    out.flush()?;
    keys.get_ref().sync_data()?;
    out.get_ref().sync_data()?;
    Ok(written)
}
/// 旧 MM 文本链路会做 UTF-8 转换。仅离线/冷端生成可逆 token。
pub fn token(k: Key) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(132);
    s.push_str("fck:");
    for b in k.encode() {
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}
impl Journal {
    pub fn start(dir: PathBuf, id: Identity, assets: Vec<String>, mode: &str) -> Result<Self> {
        ensure!(id.run > 0 && id.revision > 0, "zero audit identity");
        fs::create_dir(&dir).with_context(|| format!("new audit directory {}", dir.display()))?;
        let metadata = serde_json::json!({"format":"FCK","run":id.run,"revision":id.revision,
            "mode":mode,"retain_original":id.policy.retain_original,"assets":assets,"columns":COLUMNS,"reasons":REASONS,
            "venues":["bitget","gate","binance"],"key_bytes":64});
        fs::write(
            dir.join("manifest.json"),
            serde_json::to_vec_pretty(&metadata)?,
        )?;
        let log = File::create(dir.join("decisions.jsonl"))?;
        let bin = File::create(dir.join("from_key.bin"))?;
        let (tx, rx) = rtrb::RingBuffer::new(4096);
        let writer = thread::Builder::new()
            .name("fair-audit".into())
            .spawn(move || drain(rx, log, bin))?;
        Ok(Self {
            id,
            seq: 0,
            tx,
            writer,
            path: dir,
            paper: mode == "paper",
        })
    }
    #[inline]
    pub fn publish(&mut self, event: Snapshot) -> Result<()> {
        ensure!(
            !self.tx.is_abandoned() && self.tx.push(event).is_ok(),
            "decision audit lost at {}, stop shadow",
            self.seq
        );
        Ok(())
    }
    pub fn finish(self) -> Result<()> {
        drop(self.tx);
        let written = self
            .writer
            .join()
            .map_err(|_| anyhow::anyhow!("audit writer panicked"))??;
        ensure!(written == self.seq, "decision log incomplete");
        let mut lengths = std::collections::BTreeMap::new();
        for name in ["manifest.json", "from_key.bin", "decisions.jsonl"]
            .into_iter()
            .chain(
                [
                    "reports.jsonl",
                    "origins.jsonl",
                    "executions.jsonl",
                    "uniform.bin",
                ]
                .into_iter()
                .filter(|_| self.paper),
            )
        {
            lengths.insert(name, fs::metadata(self.path.join(name))?.len());
        }
        let data = serde_json::json!({"decisions":written,"bytes":lengths});
        let temp = self.path.join("finishing");
        fs::write(&temp, serde_json::to_vec(&data)?)?;
        fs::rename(temp, self.path.join("complete"))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fair_cross::decision::{Probe, Review, Test};
    fn sample() -> Snapshot {
        let review = Review {
            run: 9,
            revision: 1,
            asset: 0,
            venue: 1,
            side: 1,
            now: 12345,
            quote_seq: 2,
            test: Some(Test::evaluate(1, 100.02, 100., 100.01, 100.02)),
            level: (1., 12200),
        };
        let evidence = Probe::default().observe(review, &mut 0).unwrap();
        Snapshot {
            evidence,
            model: None,
            paper: None,
        }
    }
    #[test]
    fn missing_record_cannot_finalize_a_journal() {
        let path = std::env::temp_dir().join(format!("fair-audit-{}", std::process::id()));
        let id = Identity {
            run: 9,
            revision: 1,
            policy: Default::default(),
        };
        let mut j = Journal::start(path.clone(), id, vec!["XAU".into()], "price_probe").unwrap();
        assert!(Journal::start(path.clone(), id, vec![], "price_probe").is_err());
        j.seq = 1;
        j.publish(sample()).unwrap();
        j.seq = 2;
        assert!(j.finish().is_err());
        assert!(!path.join("complete").exists());
        assert_eq!(
            fs::read(path.join("from_key.bin")).unwrap(),
            sample().evidence.key.encode()
        );
        fs::remove_dir_all(path).unwrap();
    }
    #[test]
    fn full_ring_does_not_overwrite_earlier_decisions() {
        let (mut tx, mut rx) = rtrb::RingBuffer::new(1);
        let first = sample();
        let mut second = first;
        second.evidence.key.decision = 2;
        assert!(tx.push(first).is_ok());
        assert!(tx.push(second).is_err());
        assert_eq!(rx.pop().unwrap().evidence.key, first.evidence.key);
    }
}
