# Schema ของ tables ที่อยู่ใน whitelist (ai/sql_validator.py)
# ใช้ static mapping ก่อน เพราะมีจำนวน tables ไม่มาก
#
# DESIGN PRINCIPLE — Population Analytics เท่านั้น
# ทุก table ที่นี่ต้องเป็น AGGREGATE (group by) ไม่มี patient_id/full_name
# ไม่มี table ใดที่ AI เห็นแล้วระบุตัวบุคคลได้
# (marts.patient_summary, marts.cost_summary, synthea.* ถูกตัดออกจาก AI scope)

TABLE_SCHEMAS = {
    "marts.condition_summary": """
Table: marts.condition_summary  (ข้อมูลสรุปตามโรค — aggregate ทั้งระบบ)
- condition_code        text   รหัสโรค
- condition_description text   ชื่อโรค
- patient_count         bigint จำนวนผู้ป่วยที่มีโรคนี้
- total_case_count      bigint จำนวน case ทั้งหมด
- active_case_count     bigint จำนวน case ที่ยังรักษาอยู่
- resolved_case_count   bigint จำนวน case ที่หายแล้ว
- first_seen_date       date   วันที่พบครั้งแรก
- last_seen_date        date   วันที่พบล่าสุด
""",

    "marts.condition_age_summary": """
Table: marts.condition_age_summary  (โรค x กลุ่มอายุ — aggregate)
ใช้สำหรับคำถามที่เชื่อมโรคกับกลุ่มอายุ (population level)
- age_group             text   ช่วงอายุ (0-18, 19-40, 41-60, 61-80, 81+)
- condition_code        text   รหัสโรค
- condition_description text   ชื่อโรค
- patient_count         bigint จำนวนผู้ป่วยในกลุ่มนี้ที่มีโรคนี้
- active_case_count     bigint จำนวน case ที่ยังรักษาอยู่
- resolved_case_count   bigint จำนวน case ที่หายแล้ว
""",

    "marts.patient_demographic_summary": """
Table: marts.patient_demographic_summary  (ประชากร x เพศ x กลุ่มอายุ — aggregate)
ใช้สำหรับคำถามเรื่อง demographic distribution และ cost เฉลี่ย
**สำหรับคำถาม "มีผู้ป่วยกี่คน / how many patients / patient count / total patients":
  ใช้ SUM(patient_count) จาก table นี้ — ไม่ซ้ำซ้อน (แต่ละคนนับครั้งเดียว)
  ห้ามใช้ marts.condition_summary.patient_count เพราะนับซ้ำ (patient อาจมีหลายโรค)**
- age_group         text   ช่วงอายุ (0-18, 19-40, 41-60, 61-80, 81+)
- gender            text   เพศ (Male/Female)
- patient_count     bigint จำนวนผู้ป่วยในกลุ่มนี้ (ไม่ซ้ำซ้อน)
- avg_total_cost    double ค่าใช้จ่ายเฉลี่ยต่อคนในกลุ่มนี้
- avg_out_of_pocket double ค่าใช้จ่ายที่จ่ายเองเฉลี่ยต่อคนในกลุ่มนี้
""",

    "marts.cost_by_condition_age": """
Table: marts.cost_by_condition_age  (ค่าใช้จ่าย x โรค x กลุ่มอายุ — aggregate)
ใช้สำหรับคำถามเรื่องค่าใช้จ่ายแยกตามโรคและกลุ่มอายุ
- age_group             text   ช่วงอายุ (0-18, 19-40, 41-60, 61-80, 81+)
- condition_code        text   รหัสโรค
- condition_description text   ชื่อโรค
- patient_count         bigint จำนวนผู้ป่วยในกลุ่มนี้ที่มีโรคนี้
- avg_cost              double ค่าใช้จ่ายเฉลี่ยต่อคน
- total_cost            double ค่าใช้จ่ายรวมของกลุ่มนี้
""",

    "pipeline.spark_quality": """
Table: pipeline.spark_quality  (ผล Data Quality check ต่อ run)
- run_id        text    รหัส run
- table_name    text    ชื่อ table ที่ตรวจ
- rule_type     text    ประเภท rule (null_check, duplicate_check, range_check)
- column_name   text    column ที่ตรวจ
- total_rows    bigint  จำนวนแถวทั้งหมด
- failed_rows   bigint  จำนวนแถวที่ fail
- passed        boolean ผ่านหรือไม่
- run_timestamp text    เวลาที่ run
""",

    "pipeline.table_statistics": """
Table: pipeline.table_statistics  (สถิติของแต่ละ table ต่อ run)
- table_name      text   ชื่อ table
- row_count       bigint จำนวนแถว
- distinct_count  bigint จำนวนแถวที่ไม่ซ้ำ
- total_null_count bigint จำนวน null ทั้งหมด
- run_timestamp   text   เวลาที่ run
""",

    "pipeline.data_drift": """
Table: pipeline.data_drift  (เปรียบเทียบ DQ failures ระหว่าง 2 runs)
- table_name           text   ชื่อ table
- rule_type            text   ประเภท rule
- column_name          text   column
- previous_failed_rows bigint จำนวน fail รอบก่อน
- current_failed_rows  bigint จำนวน fail รอบล่าสุด
- drift_severity       text   ระดับความรุนแรง (STABLE/WARNING/CRITICAL)
- run_timestamp        text   เวลาที่ run
""",

    "pipeline.pipeline_health": """
Table: pipeline.pipeline_health  (สุขภาพรวมของ pipeline ต่อ run)
- dq_score      double  คะแนน Data Quality
- drift_score   double  คะแนน Drift
- health_score  double  คะแนนรวม
- health_label  text    (HEALTHY/WARNING/CRITICAL)
- total_rules   bigint  จำนวน rules ทั้งหมด
- passed_rules  bigint  จำนวน rules ที่ผ่าน
- run_timestamp text    เวลาที่ run
""",
}


# Keywords สำหรับ match question → table ที่เกี่ยวข้อง
TABLE_KEYWORDS = {
    "marts.condition_summary": [
        "condition", "โรค", "อาการ", "diagnosis", "พบบ่อย",
    ],
    "marts.condition_age_summary": [
        "เป็นโรค", "active", "resolved", "หาย", "อายุ.*โรค", "โรค.*อายุ",
    ],
    "marts.patient_demographic_summary": [
        "เพศ", "gender", "สัดส่วน", "ประชากร", "demographic", "กลุ่มอายุ",
        "patient", "ผู้ป่วย", "how many", "กี่คน", "total patient", "patient count",
    ],
    "marts.cost_by_condition_age": [
        "cost", "ค่าใช้จ่าย", "ค่ารักษา", "เงิน", "ราคา", "claim", "coverage",
    ],
    "pipeline.spark_quality": [
        "quality", "dq", "fail", "rule", "validation",
    ],
    "pipeline.table_statistics": [
        "statistics", "row count", "null", "สถิติ",
    ],
    "pipeline.data_drift": [
        "drift", "เปลี่ยนแปลง",
    ],
    "pipeline.pipeline_health": [
        "health", "score", "สุขภาพ", "คะแนน",
    ],
}


# คืน schema ของ tables ที่เกี่ยวข้องกับ question
# ถ้าไม่ match อะไรเลย คืนทุก table ใน marts (default สำหรับ business question)
def get_relevant_schema(question: str) -> str:
    question_lower = question.lower()

    matched_tables = set()

    for table_name, keywords in TABLE_KEYWORDS.items():
        for keyword in keywords:
            if keyword.lower() in question_lower:
                matched_tables.add(table_name)
                break

    if not matched_tables:
        # default — business question ทั่วไป ส่ง marts ทั้งหมด (aggregate)
        matched_tables = {
            "marts.condition_summary",
            "marts.condition_age_summary",
            "marts.patient_demographic_summary",
            "marts.cost_by_condition_age",
        }

    schema_text = "\n".join(
        TABLE_SCHEMAS[table_name] for table_name in matched_tables
    )

    return schema_text.strip()