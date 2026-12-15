"""Reference lookups for the synthetic DAD generator.

ICD-10-CA and CCI codes here are illustrative, at common category/rubric level.
Check them against CIHI's official classification before quoting them as exact.
Discharge disposition codes follow the DAD 2018 disposition list.
"""
import datetime as dt

# ---------------------------------------------------------------- diagnoses
DX_DESC = {
    # obstetric
    "O70.0": "First degree perineal laceration during delivery",
    "O70.1": "Second degree perineal laceration during delivery",
    "O48": "Prolonged pregnancy",
    "O42.0": "Premature rupture of membranes, labour within 24 hours",
    "O36.5": "Maternal care for known or suspected poor fetal growth",
    "O34.2": "Maternal care due to uterine scar from previous surgery",
    "O32.1": "Maternal care for breech presentation",
    "O64.1": "Obstructed labour due to breech presentation",
    "O68.0": "Labour and delivery complicated by abnormal fetal heart rate",
    "Z37.0": "Single live birth",
    # newborn
    "Z38.0": "Singleton, born in hospital",
    "P07.3": "Other preterm infants",
    "P59.9": "Neonatal jaundice, unspecified",
    "P22.1": "Transient tachypnoea of newborn",
    # listed medical / surgical
    "J44.1": "COPD with acute exacerbation",
    "J44.0": "COPD with acute lower respiratory infection",
    "I50.0": "Congestive heart failure",
    "I50.1": "Left ventricular failure",
    "J18.9": "Pneumonia, unspecified",
    "J18.1": "Lobar pneumonia, unspecified",
    "J15.9": "Bacterial pneumonia, unspecified",
    "M17.1": "Other primary gonarthrosis (knee osteoarthritis)",
    "M17.0": "Primary gonarthrosis, bilateral",
    "M16.1": "Other primary coxarthrosis (hip osteoarthritis)",
    "M16.0": "Primary coxarthrosis, bilateral",
    "S72.00": "Fracture of neck of femur, closed",
    "S72.10": "Pertrochanteric fracture, closed",
    "I63.9": "Cerebral infarction, unspecified",
    "I63.5": "Cerebral infarction due to occlusion of cerebral arteries",
    "I61.9": "Intracerebral haemorrhage, unspecified",
    "I21.4": "Acute subendocardial myocardial infarction (NSTEMI)",
    "I21.0": "Acute transmural myocardial infarction of anterior wall",
    "I21.9": "Acute myocardial infarction, unspecified",
    "A41.9": "Sepsis, unspecified",
    "A41.5": "Sepsis due to other Gram-negative organisms",
    "N39.0": "Urinary tract infection, site not specified",
    "L03.11": "Cellulitis of lower limb",
    "L03.10": "Cellulitis of upper limb",
    "K92.2": "Gastrointestinal haemorrhage, unspecified",
    "K92.1": "Melaena",
    "K25.4": "Gastric ulcer, chronic or unspecified with haemorrhage",
    "I48.9": "Atrial fibrillation, unspecified",
    "I48.0": "Paroxysmal atrial fibrillation",
    "E11.9": "Type 2 diabetes mellitus without complication",
    "F05.1": "Delirium superimposed on dementia",
    "F03": "Unspecified dementia",
    "Z51.5": "Palliative care",
    "N17.9": "Acute kidney failure, unspecified",
    "R07.4": "Chest pain, unspecified",
    "I20.0": "Unstable angina",
    "R55": "Syncope and collapse",
    "K80.0": "Calculus of gallbladder with acute cholecystitis",
    "K80.1": "Calculus of gallbladder with other cholecystitis",
    "K81.0": "Acute cholecystitis",
    "K35.8": "Acute appendicitis, other and unspecified",
    "K35.3": "Acute appendicitis with localized peritonitis",
    "K56.6": "Other and unspecified intestinal obstruction",
    "K56.5": "Intestinal adhesions with obstruction",
    "J21.9": "Acute bronchiolitis, unspecified",
    "J21.0": "Acute bronchiolitis due to respiratory syncytial virus",
    # comorbidities and complications
    "I10": "Essential (primary) hypertension",
    "N18.3": "Chronic kidney disease, stage 3",
    "J44.9": "COPD, unspecified",
    "E78.5": "Hyperlipidaemia, unspecified",
    "E66.9": "Obesity, unspecified",
    "D64.9": "Anaemia, unspecified",
    "I25.9": "Chronic ischaemic heart disease, unspecified",
    "F32.9": "Depressive episode, unspecified",
    "M81.9": "Osteoporosis, unspecified",
    "A04.7": "Enterocolitis due to Clostridioides difficile",
    "L89.1": "Pressure ulcer, stage II",
    "F05.0": "Delirium not superimposed on dementia",
    "T81.4": "Infection following a procedure",
    # other medical pool
    "K57.3": "Diverticular disease of large intestine without perforation or abscess",
    "K85.9": "Acute pancreatitis, unspecified",
    "E87.1": "Hypo-osmolality and hyponatraemia",
    "I26.9": "Pulmonary embolism without acute cor pulmonale",
    "J96.0": "Acute respiratory failure",
    "K70.3": "Alcoholic cirrhosis of liver",
    "C34.9": "Malignant neoplasm of bronchus or lung, unspecified",
    "R10.4": "Other and unspecified abdominal pain",
    "G40.9": "Epilepsy, unspecified",
    "K29.7": "Gastritis, unspecified",
    "J45.9": "Asthma, unspecified",
    "F10.3": "Alcohol withdrawal state",
    "E86.0": "Dehydration",
    "N20.0": "Calculus of kidney",
    "A08.4": "Viral intestinal infection, unspecified",
    "I80.2": "Phlebitis and thrombophlebitis of other deep vessels of lower extremities",
    # other surgical pool
    "D25.9": "Leiomyoma of uterus, unspecified",
    "C18.9": "Malignant neoplasm of colon, unspecified",
    "K40.9": "Unilateral inguinal hernia without obstruction or gangrene",
    "C61": "Malignant neoplasm of prostate",
    "C50.9": "Malignant neoplasm of breast, unspecified",
    "E04.2": "Non-toxic multinodular goitre",
    "K43.9": "Ventral hernia without obstruction or gangrene",
}

# (code, weight, minimum age) for the "Other medical" pool
POOL_MED = [
    ("K57.3", 8, 30), ("K85.9", 6, 18), ("E87.1", 6, 50), ("I26.9", 6, 18),
    ("J96.0", 5, 30), ("K70.3", 4, 30), ("C34.9", 6, 40), ("R10.4", 8, 5),
    ("G40.9", 5, 2), ("K29.7", 4, 18), ("J45.9", 5, 2), ("F10.3", 5, 18),
    ("E86.0", 6, 0), ("N20.0", 6, 18), ("A08.4", 6, 0), ("I80.2", 5, 18),
]

# (diagnosis, CCI rubric, service, female_only) for the "Other surgical" pool
POOL_SURG = [
    ("D25.9", "1.RM.89", "Gynaecology", True),
    ("C18.9", "1.NM.87", "General Surgery", False),
    ("K40.9", "1.SY.80", "General Surgery", False),
    ("C61", "1.QT.91", "Urology", None),  # None = male only
    ("C50.9", "1.YM.89", "General Surgery", True),
    ("E04.2", "1.FU.89", "General Surgery", False),
    ("K43.9", "1.SY.80", "General Surgery", False),
]

# (code, base weight, extra weight if age >= 75)
COMORBID_POOL = [
    ("I10", 30, 10), ("E11.9", 18, 4), ("N18.3", 8, 6), ("I48.9", 7, 7),
    ("J44.9", 7, 3), ("F03", 2, 9), ("E78.5", 10, 2), ("E66.9", 5, 0),
    ("D64.9", 6, 3), ("I25.9", 6, 4), ("F32.9", 5, 1), ("M81.9", 3, 5),
]

COMPLICATIONS = ["A04.7", "N39.0", "L89.1", "F05.0", "J18.9"]
SURG_COMPLICATION = "T81.4"

# ---------------------------------------------------------------- interventions
CCI_DESC = {
    "5.MD.50": "Vaginal delivery (manually assisted)",
    "5.MD.60": "Caesarean section delivery",
    "1.VG.53": "Implantation of internal device, knee joint (knee replacement)",
    "1.VA.53": "Implantation of internal device, hip joint (hip replacement)",
    "1.VC.74": "Fixation, femur",
    "1.IJ.50": "Dilation, coronary arteries (PCI)",
    "2.NF.70": "Inspection, stomach (endoscopy)",
    "1.PZ.21": "Dialysis",
    "1.OD.89": "Excision total, gallbladder (cholecystectomy)",
    "1.NT.89": "Excision total, appendix (appendectomy)",
    "1.NM.87": "Excision partial, large intestine (colectomy)",
    "1.RM.89": "Excision total, uterus (hysterectomy)",
    "1.SY.80": "Repair, abdominal wall (hernia repair)",
    "1.QT.91": "Excision radical, prostate (prostatectomy)",
    "1.YM.89": "Excision total, breast (mastectomy)",
    "1.FU.89": "Excision total, thyroid gland (thyroidectomy)",
    "1.GZ.31": "Ventilation, respiratory system (invasive ventilation)",
    "1.LZ.19": "Transfusion, circulatory system (blood transfusion)",
}

# ---------------------------------------------------------------- services
SERVICES = [
    (1, "General Medicine", "Medical"), (2, "Cardiology", "Medical"),
    (3, "Neurology", "Medical"), (4, "Palliative Care", "Medical"),
    (5, "Paediatrics", "Paediatric"), (6, "Newborn", "Paediatric"),
    (7, "Obstetrics", "Obstetric"), (8, "Gynaecology", "Surgical"),
    (9, "General Surgery", "Surgical"), (10, "Orthopaedic Surgery", "Surgical"),
    (11, "Urology", "Surgical"), (99, "Alternate Level of Care (ALC)", "ALC"),
]
SERVICE_ID = {name: sid for sid, name, _ in SERVICES}

# ---------------------------------------------------------------- dispositions (DAD 2018)
DISPOSITIONS = [
    ("04", "Home with support/referral", "Home with support"),
    ("05", "Private home", "Home"),
    ("08", "Cadaveric donor", "Other"),
    ("09", "Stillbirth", "Other"),
    ("10", "Transfer to inpatient care", "Transfer"),
    ("20", "Transfer to ED and ambulatory care", "Transfer"),
    ("30", "Transfer to residential care (long-term care, hospice)", "Long-term care"),
    ("40", "Transfer to group/supportive living", "Supportive living"),
    ("61", "Absent without leave (AWOL)", "Left"),
    ("62", "Left against medical advice", "Left"),
    ("72", "Died in facility", "Died"),
    ("73", "Medical assistance in dying (MAID)", "Died"),
    ("74", "Suicide in facility", "Died"),
    ("90", "Transfer to correctional facility", "Other"),
]

# ---------------------------------------------------------------- hospital network (fictional)
# Sites are fictional, with generic names. Postal areas (FSAs) are real, in Ontario Health Central region.
SITES = [
    # id, code, name, setting, peer group, share of volume, LOS factor, ALC factor, boarding factor
    (1, "TCH", "Teaching Hospital", "Urban", "Teaching", 0.48, 1.00, 0.80, 1.20),
    (2, "CHN", "Community Hospital North", "Suburban", "Community-Large", 0.24, 1.00, 1.00, 1.00),
    (3, "CHE", "Community Hospital East", "Suburban", "Community-Medium", 0.20, 1.00, 1.05, 0.95),
    (4, "RUR", "Rural Hospital", "Rural", "Small/Rural", 0.08, 1.05, 1.70, 0.70),
]

# Case mix multipliers by site (case_id -> factor); anything missing = 1.0
SITE_CASE_FACTOR = {
    1: {9: 1.6, 10: 1.5, 11: 1.2, 6: 1.2, 7: 1.2, 27: 1.25, 8: 1.1},
    2: {},
    3: {17: 1.2},
    4: {6: 0.15, 7: 0.15, 27: 0.4, 10: 0.6, 9: 0.6, 17: 1.6, 18: 1.4, 12: 1.3, 1: 0.8, 2: 0.6},
}

# Postal areas (FSA) near each site with a neighbourhood income quintile (1 = lowest).
# Quintiles are approximate, assigned for this synthetic project.
SITE_FSA = {
    1: [("M3H", 3), ("M3J", 2), ("M3K", 3), ("M3L", 2), ("M3M", 1), ("M3N", 1),
        ("M2J", 3), ("M2K", 4), ("M2N", 4), ("M2R", 3), ("M6L", 1), ("M9L", 1)],
    2: [("L4B", 5), ("L4C", 4), ("L4E", 4), ("L4S", 5), ("L3T", 3), ("L6A", 5)],
    3: [("L3X", 4), ("L3Y", 3), ("L4G", 4), ("L9N", 3), ("L4A", 4)],
    4: [("L3Z", 3), ("L0G", 3), ("L0L", 2), ("L9S", 2)],
}

# ---------------------------------------------------------------- Ontario statutory holidays
HOLIDAYS = {dt.date(*d) for d in [
    (2024, 3, 29), (2024, 5, 20), (2024, 7, 1), (2024, 9, 2), (2024, 10, 14),
    (2024, 12, 25), (2024, 12, 26), (2025, 1, 1), (2025, 2, 17), (2025, 4, 18),
    (2025, 5, 19), (2025, 7, 1), (2025, 9, 1), (2025, 10, 13), (2025, 12, 25),
    (2025, 12, 26), (2026, 1, 1), (2026, 2, 16),
]}
