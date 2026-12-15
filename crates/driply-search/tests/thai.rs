//! Thai keyword search: a small hand-made recall check (docs/bench/thai-keyword-recall.md).
//!
//! How the set was built: 30 short documents written for this test in the style of
//! Thai laws, government notices and agency guidance (plus three English and two
//! mixed Thai/English ones), and 45 queries written the way a person would type them:
//! a word that sits inside a longer compound in the document ("บัตรประชาชน" against
//! "บัตรประจำตัวประชาชน", "ค่าไฟ" against "ค่าไฟฟ้า"), Arabic digits against Thai
//! digits in the document, place names, transliterated words, English acronyms inside
//! Thai text, and plain English. Each query's relevant documents were chosen by hand
//! when it was written, before any measurement. The texts are not taken from any
//! real document.
//!
//! Run with `cargo test -p driply-search --test thai -- --nocapture` to see the table.

mod common;
use common::*;
use driply_search::{analyze_with, Access, SearchIndex, SearchRequest, Segmentation};
use std::collections::{BTreeSet, HashMap};

pub const DOCS: &[(&str, &str)] = &[
    ("d01", "พระราชบัญญัติคุ้มครองข้อมูลส่วนบุคคล พ.ศ. ๒๕๖๒ กำหนดให้ผู้ควบคุมข้อมูลส่วนบุคคลต้องแจ้งวัตถุประสงค์ของการเก็บรวบรวมข้อมูลให้เจ้าของข้อมูลทราบก่อนหรือในขณะเก็บรวบรวม"),
    ("d02", "ประมวลรัษฎากร มาตรา ๔๐ กำหนดประเภทของเงินได้พึงประเมินที่ต้องเสียภาษีเงินได้บุคคลธรรมดา รวมถึงเงินเดือน ค่าจ้าง และโบนัส"),
    ("d03", "ผู้ประกอบการจดทะเบียนภาษีมูลค่าเพิ่มต้องยื่นแบบ ภ.พ.๓๐ ภายในวันที่ ๑๕ ของเดือนถัดไป ไม่ว่าจะมีการขายสินค้าหรือให้บริการหรือไม่"),
    ("d04", "ตามพระราชบัญญัติคุ้มครองแรงงาน พ.ศ. ๒๕๔๑ นายจ้างต้องจัดให้ลูกจ้างมีวันหยุดพักผ่อนประจำปีไม่น้อยกว่าปีละหกวันทำงาน"),
    ("d05", "ลูกจ้างซึ่งถูกเลิกจ้างโดยไม่มีความผิดมีสิทธิได้รับค่าชดเชยตามระยะเวลาการทำงาน ตั้งแต่สามสิบวันจนถึงสี่ร้อยวัน"),
    ("d06", "กรมการปกครองประกาศให้ประชาชนที่มีอายุครบ ๗ ปีบริบูรณ์ต้องยื่นคำขอมีบัตรประจำตัวประชาชนภายในหกสิบวัน"),
    ("d07", "สำนักงานคณะกรรมการการเลือกตั้งจังหวัดศรีสะเกษเปิดรับสมัครผู้สมัครรับเลือกตั้งสมาชิกสภาองค์การบริหารส่วนจังหวัด"),
    ("d08", "หน่วยงานของรัฐต้องจัดทำแผนพัฒนารัฐบาลดิจิทัลและเปิดเผยข้อมูลสาธารณะในรูปแบบที่เครื่องคอมพิวเตอร์อ่านได้ (Open Data)"),
    ("d09", "การจัดซื้อจัดจ้างภาครัฐที่มีวงเงินเกิน ๕๐๐,๐๐๐ บาท ให้ใช้วิธีประกาศเชิญชวนทั่วไปผ่านระบบ e-GP ของกรมบัญชีกลาง"),
    ("d10", "ศาลปกครองมีอำนาจพิจารณาพิพากษาคดีพิพาทระหว่างหน่วยงานทางปกครองหรือเจ้าหน้าที่ของรัฐกับเอกชน"),
    ("d11", "ผู้ใดขับรถในขณะเมาสุราต้องระวางโทษจำคุกไม่เกินหนึ่งปี หรือปรับตั้งแต่สองหมื่นบาทถึงหนึ่งแสนบาท หรือทั้งจำทั้งปรับ และศาลต้องสั่งพักใช้ใบอนุญาตขับขี่"),
    ("d12", "สัญญาเช่าอสังหาริมทรัพย์ที่มีกำหนดเวลาเกินสามปีต้องทำเป็นหนังสือและจดทะเบียนต่อพนักงานเจ้าหน้าที่ มิฉะนั้นจะฟ้องร้องบังคับคดีได้เพียงสามปี"),
    ("d13", "บริษัทต้องจัดทำงบการเงินตามมาตรฐานการรายงานทางการเงิน (TFRS) และยื่นต่อกรมพัฒนาธุรกิจการค้าภายในหนึ่งเดือนนับแต่วันที่ที่ประชุมผู้ถือหุ้นอนุมัติ"),
    ("d14", "สำนักงานคณะกรรมการอาหารและยา (อย.) อนุญาตให้นำเข้าเครื่องมือแพทย์ได้เมื่อผู้นำเข้าได้รับใบอนุญาตและขึ้นทะเบียนผลิตภัณฑ์แล้ว"),
    ("d15", "กระทรวงสาธารณสุขแนะนำให้ประชาชนฉีดวัคซีนป้องกันไข้หวัดใหญ่ปีละครั้ง โดยเฉพาะผู้สูงอายุและหญิงตั้งครรภ์"),
    ("d16", "ระบบบริหารความมั่นคงปลอดภัยสารสนเทศตามมาตรฐาน ISO/IEC 27001 ช่วยให้องค์กรควบคุมความเสี่ยงด้านไซเบอร์อย่างเป็นระบบ"),
    ("d17", "พระราชบัญญัติการรักษาความมั่นคงปลอดภัยไซเบอร์ พ.ศ. ๒๕๖๒ กำหนดหน้าที่ของหน่วยงานโครงสร้างพื้นฐานสำคัญทางสารสนเทศในการรายงานภัยคุกคาม"),
    ("d18", "การไฟฟ้าส่วนภูมิภาคปรับอัตราค่าไฟฟ้าผันแปร (Ft) สำหรับงวดเดือนมกราคมถึงเมษายน ๒๕๖๘"),
    ("d19", "ผู้ขอรับใบอนุญาตก่อสร้างอาคารต้องยื่นแบบแปลนที่มีวิศวกรและสถาปนิกลงนามรับรองต่อองค์กรปกครองส่วนท้องถิ่น"),
    ("d20", "กองทุนประกันสังคมจ่ายเงินทดแทนการขาดรายได้กรณีว่างงานร้อยละห้าสิบของค่าจ้างเป็นเวลาไม่เกินหนึ่งร้อยแปดสิบวัน"),
    ("d21", "ธนาคารแห่งประเทศไทยกำหนดให้ผู้ให้บริการชำระเงินทางอิเล็กทรอนิกส์ต้องยืนยันตัวตนลูกค้า (KYC) ก่อนเปิดบัญชี"),
    ("d22", "โครงการก่อสร้างรถไฟความเร็วสูงเชื่อมสามสนามบินมีระยะทางประมาณ ๒๒๐ กิโลเมตร"),
    ("d23", "นักท่องเที่ยวต่างชาติที่เดินทางเข้าราชอาณาจักรต้องมีหนังสือเดินทางที่มีอายุเหลือไม่น้อยกว่าหกเดือน"),
    ("d24", "กรมป่าไม้ห้ามมิให้ผู้ใดตัดไม้หวงห้ามในเขตป่าสงวนแห่งชาติโดยไม่ได้รับอนุญาต"),
    ("d25", "สภามหาวิทยาลัยอนุมัติหลักสูตรวิทยาศาสตรมหาบัณฑิต สาขาวิชาปัญญาประดิษฐ์ (Artificial Intelligence) ปีการศึกษา ๒๕๖๗"),
    ("d26", "The Personal Data Protection Act requires a data controller to notify the data subject of the purpose of collection."),
    ("d27", "Employers must pay severance to employees dismissed without cause, based on their length of service."),
    ("d28", "Public procurement above 500,000 baht must be announced through the e-GP system."),
    ("d29", "คู่มือการใช้งาน API สำหรับนักพัฒนา: ส่งคำขอแบบ HTTPS พร้อม token ที่ได้รับจากระบบยืนยันตัวตน OAuth 2.0"),
    ("d30", "เทศบาลนครเชียงใหม่ขอความร่วมมืองดเผาขยะและวัชพืชในช่วงฤดูหมอกควัน เพื่อลดฝุ่นละออง PM2.5"),
];

/// (query, relevant documents)
pub const QUERIES: &[(&str, &[&str])] = &[
    ("ข้อมูลส่วนบุคคล", &["d01"]),
    ("วันหยุดพักผ่อนประจำปี", &["d04"]),
    ("ค่าชดเชย เลิกจ้าง", &["d05"]),
    ("ภาษีมูลค่าเพิ่ม", &["d03"]),
    ("ภ.พ.30", &["d03"]),
    ("มาตรา 40 เงินได้พึงประเมิน", &["d02"]),
    ("บัตรประชาชน", &["d06"]),
    ("ศรีสะเกษ", &["d07"]),
    ("รัฐบาลดิจิทัล", &["d08"]),
    ("Open Data", &["d08"]),
    ("จัดซื้อจัดจ้าง 500,000 บาท", &["d09"]),
    ("e-GP", &["d09", "d28"]),
    ("ศาลปกครอง", &["d10"]),
    ("เมาสุรา ขับรถ", &["d11"]),
    ("ใบอนุญาตขับขี่", &["d11"]),
    ("สัญญาเช่า", &["d12"]),
    ("จดทะเบียน อสังหาริมทรัพย์", &["d12"]),
    ("งบการเงิน TFRS", &["d13"]),
    ("เครื่องมือแพทย์", &["d14"]),
    ("อย.", &["d14"]),
    ("วัคซีนไข้หวัดใหญ่", &["d15"]),
    ("ISO 27001", &["d16"]),
    ("ความมั่นคงปลอดภัยไซเบอร์", &["d17", "d16"]),
    ("ค่าไฟ Ft", &["d18"]),
    ("2568", &["d18"]),
    ("ใบอนุญาตก่อสร้างอาคาร", &["d19"]),
    ("ประกันสังคม ว่างงาน", &["d20"]),
    ("KYC", &["d21"]),
    ("ชำระเงินอิเล็กทรอนิกส์", &["d21"]),
    ("รถไฟความเร็วสูง", &["d22"]),
    ("220 กิโลเมตร", &["d22"]),
    ("หนังสือเดินทาง", &["d23"]),
    ("ป่าสงวน", &["d24"]),
    ("ปัญญาประดิษฐ์", &["d25"]),
    ("Artificial Intelligence", &["d25"]),
    ("หลักสูตร 2567", &["d25"]),
    ("personal data protection", &["d26"]),
    ("severance pay", &["d27"]),
    ("OAuth token", &["d29"]),
    ("PM2.5 ฝุ่น", &["d30"]),
    ("หมอกควัน", &["d30"]),
    ("เชียงใหม่", &["d30"]),
    ("แรงงาน", &["d04"]),
    ("ผู้สูงอายุ", &["d15"]),
    ("ไม้หวงห้าม", &["d24"]),
];

/// BM25 over `analyze_with(mode)`, the same formula as the built-in index, so each
/// way of cutting words can be measured on its own.
type Analyzed = Vec<(&'static str, HashMap<String, u32>, u32)>;

fn analyze_docs(mode: Segmentation) -> Analyzed {
    DOCS.iter()
        .map(|(id, text)| {
            let mut tf = HashMap::new();
            let tokens = analyze_with(text, mode);
            for t in &tokens {
                *tf.entry(t.text.clone()).or_insert(0) += 1;
            }
            (*id, tf, tokens.len() as u32)
        })
        .collect()
}

fn rank(docs: &Analyzed, mode: Segmentation, query: &str) -> Vec<&'static str> {
    let n = docs.len() as f32;
    let avg = docs.iter().map(|d| d.2 as f32).sum::<f32>() / n;
    let terms: BTreeSet<String> = analyze_with(query, mode).into_iter().map(|t| t.text).collect();
    let mut scored: Vec<(f32, &str)> = docs
        .iter()
        .map(|(id, tf, len)| {
            let mut s = 0.0;
            for t in &terms {
                let df = docs.iter().filter(|d| d.1.contains_key(t)).count() as f32;
                if let Some(f) = tf.get(t) {
                    let idf = (1.0 + (n - df + 0.5) / (df + 0.5)).ln();
                    let f = *f as f32;
                    s += idf * f * 2.2 / (f + 1.2 * (0.25 + 0.75 * *len as f32 / avg));
                }
            }
            (s, *id)
        })
        .filter(|(s, _)| *s > 0.0)
        .collect();
    scored.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(b.1)));
    scored.into_iter().map(|(_, id)| id).collect()
}

/// (recall@5 over all relevant documents, share of queries whose first hit is relevant, failed queries)
fn measure(search: impl Fn(&str) -> Vec<String>) -> (f32, f32, Vec<&'static str>) {
    let (mut found, mut total, mut first) = (0, 0, 0);
    let mut failed = Vec::new();
    for (q, relevant) in QUERIES {
        let hits = search(q);
        let top: Vec<&str> = hits.iter().take(5).map(String::as_str).collect();
        let n = relevant.iter().filter(|r| top.contains(r)).count();
        found += n;
        total += relevant.len();
        if n < relevant.len() {
            failed.push(*q);
        }
        if top.first().is_some_and(|h| relevant.contains(h)) {
            first += 1;
        }
    }
    (found as f32 / total as f32, first as f32 / QUERIES.len() as f32, failed)
}

#[test]
fn thai_recall_by_segmentation() {
    let modes = [
        ("runs of letters (first version)", Segmentation::Runs),
        ("character pairs only", Segmentation::PairsOnly),
        ("ICU4X LSTM", Segmentation::Lstm),
        ("ICU4X dictionary (default)", Segmentation::Dictionary),
        ("dictionary + pairs", Segmentation::DictionaryAndPairs),
    ];
    println!("| Cutting words | recall@5 | first hit relevant | queries missing a relevant document |");
    println!("|---|---|---|---|");
    let mut results = HashMap::new();
    for (label, mode) in modes {
        let docs = analyze_docs(mode);
        let (recall, first, failed) =
            measure(|q| rank(&docs, mode, q).into_iter().map(str::to_string).collect::<Vec<_>>());
        println!("| {label} | {:.0}% | {:.0}% | {} |", recall * 100.0, first * 100.0, failed.join(", "));
        results.insert(mode, recall);
    }
    // The measured order this test protects. Exact numbers are in the bench document.
    assert!(results[&Segmentation::Runs] < 0.6, "the old tokenizer was poor on Thai");
    assert!(results[&Segmentation::Dictionary] >= 0.95);
    assert!(results[&Segmentation::Dictionary] >= results[&Segmentation::Lstm]);
}

#[test]
fn the_indexes_find_thai_through_the_whole_pipeline() {
    for (keyword, vector) in engines() {
        let temp = Temp::new("thai");
        let db = temp.db();
        for (id, text) in DOCS {
            put(&db, &doc(id, text, &["*"]));
        }
        let index = SearchIndex::open(&db, config(keyword, vector, None)).unwrap();
        index.sync(&db).unwrap();
        let (recall, first, failed) = measure(|q| {
            let r = index.search(&db, &SearchRequest::keyword(q, 5), &Access::all()).unwrap();
            r.hits.into_iter().map(|h| h.document.id).collect()
        });
        println!(
            "{keyword:?}: recall@5 {:.0}%, first hit relevant {:.0}%, missing: {failed:?}",
            recall * 100.0,
            first * 100.0
        );
        assert!(recall >= 0.95, "{keyword:?}: {failed:?}");
        assert!(first >= 0.85, "{keyword:?}");
    }
}

#[test]
fn thai_digits_in_queries_match_arabic_digits_in_documents_and_back() {
    let temp = Temp::new("thai-digits");
    let db = temp.db();
    put(&db, &doc("arabic", "ประกาศ ณ วันที่ 15 มกราคม 2568", &["*"]));
    put(&db, &doc("thai", "ประกาศ ณ วันที่ ๒๐ มีนาคม ๒๕๖๙", &["*"]));
    let (keyword, vector) = engines()[0];
    let search = SearchIndex::open(&db, config(keyword, vector, None)).unwrap();
    search.sync(&db).unwrap();
    let ids = |q: &str| -> Vec<String> {
        search
            .search(&db, &SearchRequest::keyword(q, 5), &Access::all())
            .unwrap()
            .hits
            .into_iter()
            .map(|h| h.document.id)
            .collect()
    };
    assert_eq!(ids("๒๕๖๘"), ["arabic"]);
    assert_eq!(ids("2569"), ["thai"]);
}
