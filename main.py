#!/usr/bin/env python3
"""
Activity Dashboards Pipeline
Auto-generated cron pipeline — activity dashboards

Ported from the DS_batches_data notebook, wrapped for unattended GitHub
Actions execution:
  - Auth via env vars / service account instead of Colab's interactive auth.
  - requests.post is patched to use a retry-hardened Session (connection
    resets / 5xx / 429 are retried automatically), matching the fix applied
    to the main Assignment Automation Pipeline for card 9913-style failures.
  - Any uncaught exception exits non-zero so the GitHub Actions run goes red.
"""

import os
import sys
import json
import time
import traceback

import requests
import pandas as pd
import gspread
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from gspread_dataframe import set_with_dataframe
from google.oauth2.service_account import Credentials

start_time = time.time()

# -------------------- ENV & AUTH --------------------
sec = os.getenv("ASHRITHA_SECRET_KEY")
User_name = os.getenv("METABASE_USERNAME") or os.getenv("USERNAME")
service_account_json = os.getenv("SERVICE_ACCOUNT_JSON")
MB_URL = os.getenv("METABASE_URL")

missing = [n for n, v in [
    ("ASHRITHA_SECRET_KEY", sec),
    ("METABASE_USERNAME/USERNAME", User_name),
    ("SERVICE_ACCOUNT_JSON", service_account_json),
    ("METABASE_URL", MB_URL),
] if not v]
if missing:
    raise ValueError(f"❌ Missing environment variables: {', '.join(missing)}")

service_info = json.loads(service_account_json)
creds = Credentials.from_service_account_info(
    service_info,
    scopes=[
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive",
    ],
)
gc = gspread.authorize(creds)

METABASE_BASE = "https://metabase-lierhfgoeiwhr.newtonschool.co"

# -------------------- RETRY-HARDENED SESSION --------------------
# Same fix as the main Assignment Automation Pipeline: ConnectionError /
# ECONNRESET, 429, and 5xx are retried at the transport level instead of
# failing the whole job on the first hiccup.
SESSION = requests.Session()
_adapter = HTTPAdapter(
    max_retries=Retry(
        total=4,
        connect=4,
        read=2,
        backoff_factor=5,             # 5s, 10s, 20s, 40s
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=frozenset(["POST", "GET"]),
        raise_on_status=False,
        respect_retry_after_header=True,
    ),
    pool_connections=10,
    pool_maxsize=10,
)
SESSION.mount("https://", _adapter)
SESSION.mount("http://", _adapter)

# Every requests.post(...) call in the ported notebook code below now goes
# through the retry-hardened session automatically — no need to edit each
# call site individually.
requests.post = SESSION.post

token = None


def refresh_metabase_token():
    global token
    res = SESSION.post(
        MB_URL,
        headers={"Content-Type": "application/json"},
        json={"username": User_name, "password": sec},
        timeout=(15, 60),
    )
    res.raise_for_status()
    token = res.json()["id"]
    print("✅ Metabase session token refreshed")


refresh_metabase_token()

print("🔎 ENV CHECK")
print(f"   MB user           : {'[SET]' if User_name else '[MISSING]'}")
print(f"   SA client_email   : {service_info.get('client_email')}")
print(f"   Token acquired    : {bool(token)}")

# ═══════════════════════════════════════════════════════════════════════════
# PIPELINE BODY (ported from notebook cells: 47-54)
# ═══════════════════════════════════════════════════════════════════════════
try:
    # ──────────────────────────────────────────────────────────────────────
    # Cell 47
    # ──────────────────────────────────────────────────────────────────────
    import pandas as pd
    import numpy as np
    import gspread
    import requests
    from gspread_dataframe import set_with_dataframe

    res = requests.post(
        'https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/11385/query/json',
        headers={
            'Content-Type': 'application/json',
            'X-Metabase-Session': token
        },
        timeout=3600
    )

    df_activity = pd.DataFrame(res.json())
    df_activity['user_id'] = df_activity['user_id'].astype(str).str.strip()

    print(f"✓ Loaded {len(df_activity)} rows of activity data")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 2: Load Groomers Data
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n📥 STEP 2: Load Groomers Data")

    workbook_groomers = gc.open('Groomers')
    worksheet_groomers = workbook_groomers.worksheet('Groomers')
    data_groomers = worksheet_groomers.get_all_values()

    df_groomers = pd.DataFrame(data_groomers[1:], columns=data_groomers[0])
    df_groomers = df_groomers.rename(columns={'UserID': 'user_id'})
    df_groomers['user_id'] = df_groomers['user_id'].astype(str).str.strip()

    print(f"✓ Loaded {len(df_groomers)} rows from Groomers sheet")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 3: Filter Groomers - Remove Refunded/Unavailable Students
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n🔍 STEP 3: Filter Groomers Data")

    df_groomers_clean = df_groomers[
        (df_groomers['Enrolled Status'] != 'Refund Requested') &
        (df_groomers['Phase'] != 'Unavailable') &
        (df_groomers['Enrolled Status'] != 'DPD/Foreclosed')
    ].copy()

    approved_ids = df_groomers_clean['user_id'].unique().tolist()

    print(f"✓ Approved Students: {len(approved_ids)}")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 4: Load Master Data (Demographics)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n📥 STEP 4: Load Master Data")

    try:
        workbook_master = gc.open('DS Full program - All Intake 2026')
        worksheet_master = workbook_master.worksheet('Master Data 2023-2026')
        data_master = worksheet_master.get_all_values()

        df_master = pd.DataFrame(data_master[1:], columns=data_master[0])
        df_master = df_master.rename(columns={'User ID ': 'user_id'})
        df_master['user_id'] = df_master['user_id'].astype(str).str.strip()

        # Filter 2026 batches only
        df_master = df_master[df_master['Batch'].str.contains('2026', na=False)].copy()
        df_master = df_master[~df_master['Persona'].isin(['NF', '#N/A']) & df_master['Persona'].notna()].copy()

        print(f"✓ Loaded {len(df_master)} rows from Master Data")
        print(f"  Available columns: {list(df_master.columns)}")

        master_data_available = True
    except Exception as e:
        print(f"⚠️  Could not load Master Data: {e}")
        master_data_available = False

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 5: Merge Activity + Groomers
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n🔗 STEP 5: Merge Activity + Groomers Data")

    df_activity_filtered = df_activity[df_activity['user_id'].isin(approved_ids)].copy()
    df_merged = df_activity_filtered.merge(
        df_groomers_clean[['user_id', 'Enrolled Status', 'Phase']],
        on='user_id',
        how='left'
    )

    print(f"✓ Activity: {len(df_activity)} → {len(df_merged)} (after Groomers filter)")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 6: Merge with Master Data (if available)
    # ═══════════════════════════════════════════════════════════════════════════
    if master_data_available:
        print("\n🔗 STEP 6: Merge with Master Data")

        # Dynamically select available columns from Master Data
        available_master_cols = ['user_id']

        # List of columns we want (in order of preference)
        desired_cols = ['Persona', 'Age Bracket', 'Apti Bucket', 'CTC Bracket', "Learner's Brackets",
                       '12th Bucket', 'Placeability Bucket', 'Background', 'Financial Status Cleaned','Placeability Buckets',
                       'Employment Status', 'Batch', 'Batch Name','Grad CGPA',' Grad bin','Working ','Work ex bracket',
                'Age bracket','CTC bracket','Fin Bucket']

        for col in desired_cols:
            if col in df_master.columns:
                available_master_cols.append(col)

        print(f"  Merging columns: {available_master_cols[1:]}")  # Skip user_id in print

        df_merged = df_merged.merge(
            df_master[available_master_cols],
            on='user_id',
            how='left'
        )

        print(f"✓ Merged with Master Data")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 7: Add Inactivity Calculations
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n📊 STEP 7: Compute Inactivity Metrics")

    # A week only counts as "inactive" if that week has actually STARTED for the
    # batch yet. Otherwise a brand-new batch would show every future week as
    # inactive for every student, which isn't a real signal -- it just hasn't
    # happened yet. weeks_elapsed tells us the most recent week_index that has
    # actually begun, based on batch_month_start.
    df_merged['batch_month_start'] = pd.to_datetime(df_merged['batch_month_start'], errors='coerce')
    today = pd.Timestamp.now().normalize()
    df_merged['weeks_elapsed'] = ((today - df_merged['batch_month_start']).dt.days // 7).clip(lower=-1)

    activity_columns = [col for col in df_merged.columns
                       if col.startswith('w') and col.endswith('_latest_activity_date')]

    for col in activity_columns:
        week_num = int(col.split('_')[0].replace('w', ''))
        week_available = df_merged['weeks_elapsed'] >= week_num

        # NaN (not 0 or 1) when the week hasn't started yet -- "not yet due",
        # not "inactive". Only counted as inactive/active once it's actually elapsed.
        df_merged[f'inactive_w{week_num}'] = np.where(
            week_available,
            df_merged[col].isna().astype(int),
            np.nan
        )

    print(f"✓ Added inactivity flags for {len(activity_columns)} weeks (NaN where the week hasn't started yet)")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 8: Add Time-Spent Buckets
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n⏱️  STEP 8: Classify Time-Spent Buckets")

    for col in activity_columns:
        week_num = int(col.split('_')[0].replace('w', ''))
        bucket_col = col.replace('_latest_activity_date', '_time_spent_bucket')
        week_available = df_merged['weeks_elapsed'] >= week_num

        df_merged[bucket_col] = np.where(
            ~week_available,
            'Not Yet Started',
            np.where(df_merged[col].notna(), 'Active', 'No Activity')
        )

    print(f"✓ Added time-spent classification (distinguishing 'Not Yet Started' from actual inactivity)")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 9: Upload to Google Sheets
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n☁️  STEP 9: Upload to Google Sheets\n")

    sheet = gc.open_by_key('1OVxh7NkJ5hvbL2lhFH_YTRvt-Yxxqn3pLkJNSUz1lrI')

    try:
        worksheet = sheet.worksheet("Activity_Data_WOW")
        worksheet.clear()
        set_with_dataframe(worksheet, df_merged, include_index=False, include_column_header=True)
        print("✓ Uploaded: Activity_Data_WOW")
    except:
        worksheet = sheet.add_worksheet("Activity_Data_WOW", rows=5000, cols=100)
        set_with_dataframe(worksheet, df_merged, include_index=False, include_column_header=True)
        print("✓ Created & Uploaded: Activity_Data_WOW")

    # ──────────────────────────────────────────────────────────────────────
    # Cell 48
    # ──────────────────────────────────────────────────────────────────────
    import pandas as pd
    import numpy as np
    import gspread
    import requests
    from gspread_dataframe import set_with_dataframe


    # ═══════════════════════════════════════════════════════════════════════════
    # HELPER FUNCTION: Load and Merge Data
    # ═══════════════════════════════════════════════════════════════════════════

    def load_and_merge_data(metabase_card_id, data_type_name):
        """Load activity data + Groomers + Master Data"""

        print(f"📥 Loading {data_type_name} Data")

        # Load Activity Data from Metabase
        res = requests.post(
            f'https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/{metabase_card_id}/query/json',
            headers={
                'Content-Type': 'application/json',
                'X-Metabase-Session': token
            },
            timeout=3600
        )

        df_activity = pd.DataFrame(res.json())
        df_activity['user_id'] = df_activity['user_id'].astype(str).str.strip()
        print(f"  ✓ Loaded {len(df_activity)} rows")

        # Filter by approved students
        df_activity_filtered = df_activity[df_activity['user_id'].isin(approved_ids)].copy()

        # Merge with Groomers
        df_merged = df_activity_filtered.merge(
            df_groomers_clean[['user_id', 'Enrolled Status', 'Phase']],
            on='user_id',
            how='left'
        )

        # Merge with Master Data (dynamically)
        if master_data_available:
            available_master_cols = ['user_id']
            desired_cols = ['Persona', 'Age Bracket', 'Apti Bucket', 'CTC Bracket', "Learner's Brackets",
                       '12th Bucket', 'Placeability Bucket', 'Background', 'Financial Status Cleaned','Placeability Buckets',
                       'Employment Status', 'Batch', 'Batch Name','Grad CGPA',' Grad bin','Working ','Work ex bracket',
                'Age bracket','CTC bracket','Fin Bucket']
            for col in desired_cols:
                if col in df_master.columns:
                    available_master_cols.append(col)

            df_merged = df_merged.merge(
                df_master[available_master_cols],
                on='user_id',
                how='left'
            )

        return df_merged


    # ═══════════════════════════════════════════════════════════════════════════
    # HELPER FUNCTION: Calculate Cohort Retention (Student Level Only)
    # ═══════════════════════════════════════════════════════════════════════════

    def _periods_elapsed(df, period_type):
        """
        How many periods have actually started for each row's batch, based on
        batch_month_start vs today. Different period types use different
        definitions:
            WOW  -> 7-day blocks
            15D  -> 15-day blocks
            MOM  -> calendar-month difference (matches how the MOM activity
                    card itself computes month_index -- NOT a fixed 30-day
                    block, so a batch started on the 28th still gets credit
                    for "this month" almost immediately)
        Returns a Series aligned to df's index; NaN if batch_month_start is
        missing for that row (treated as "nothing has elapsed" downstream).
        """
        batch_start = pd.to_datetime(df['batch_month_start'], errors='coerce')
        today = pd.Timestamp.now().normalize()

        if period_type == 'WOW':
            return ((today - batch_start).dt.days // 7)
        elif period_type == '15D':
            return ((today - batch_start).dt.days // 15)
        elif period_type == 'MOM':
            return (
                (today.year - batch_start.dt.year) * 12
                + (today.month - batch_start.dt.month)
            )
        else:
            raise ValueError(f"Unknown period_type: {period_type!r}")


    def _period_index(period_col: str) -> int:
        """Extracts the numeric index from a period name like 'w3', 'p12', 'm0'."""
        return int(''.join(ch for ch in period_col if ch.isdigit()))


    def calculate_cohort_retention(df, period_columns, base_period, comparison_periods, period_type):
        """
        Calculate student-level cohort retention.

        A period only gets a real inactive 0/1 flag once it has actually
        started for that batch (per _periods_elapsed) -- otherwise it's NaN
        ("not yet due"), not "inactive". This also flows through to
        cohort_base and still_inactive_base_to_X: if either side of the
        comparison hasn't happened yet, the result is NaN rather than a
        (wrong) False/0.
        """
        if 'batch_month_start' not in df.columns:
            raise KeyError(
                "batch_month_start column not found -- required to determine "
                "which periods have actually elapsed for each batch."
            )

        periods_elapsed = _periods_elapsed(df, period_type)

        # Create inactivity flags -- NaN if that period hasn't started yet
        for col in period_columns:
            activity_col = f'{col}_latest_activity_date'
            if activity_col in df.columns:
                idx = _period_index(col)
                available = periods_elapsed >= idx
                df[f'inactive_{col}'] = np.where(
                    available,
                    df[activity_col].isna().astype(int),
                    np.nan
                )

        # Mark base cohort (NaN if the base period itself hasn't started for that batch)
        df['cohort_base'] = df[f'inactive_{base_period}']

        # Calculate cohort retention flags for ALL comparison periods.
        # NaN if EITHER the base or the comparison period hasn't happened yet --
        # a batch that hasn't reached w6 shouldn't show "still_inactive_base_to_w6"
        # as False (implying "fine, they're active") when really it's just unknown.
        for period in comparison_periods:
            base_valid = df['cohort_base'].notna()
            comp_valid = df[f'inactive_{period}'].notna()
            both_valid = base_valid & comp_valid

            df[f'still_inactive_base_to_{period}'] = np.where(
                both_valid,
                ((df['cohort_base'] == 1) & (df[f'inactive_{period}'] == 1)).astype(int),
                np.nan
            )

        return df


    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 1: Load Groomers and Master Data (Once)
    # ═══════════════════════════════════════════════════════════════════════════
    print("📥 STEP 1: Load Groomers Data")

    workbook_groomers = gc.open('Groomers')
    worksheet_groomers = workbook_groomers.worksheet('Groomers')
    data_groomers = worksheet_groomers.get_all_values()

    df_groomers = pd.DataFrame(data_groomers[1:], columns=data_groomers[0])
    df_groomers = df_groomers.rename(columns={'UserID': 'user_id'})
    df_groomers['user_id'] = df_groomers['user_id'].astype(str).str.strip()

    df_groomers_clean = df_groomers[
        (df_groomers['Enrolled Status'] != 'Refund Requested') &
        (df_groomers['Phase'] != 'Unavailable') &
        (df_groomers['Enrolled Status'] != 'DPD/Foreclosed')
    ].copy()

    approved_ids = df_groomers_clean['user_id'].unique().tolist()
    print(f"✓ Approved Students: {len(approved_ids)}")

    print("\n📥 STEP 2: Load Master Data")

    try:
        workbook_master = gc.open('DS Full program - All Intake 2026')
        worksheet_master = workbook_master.worksheet('Master Data 2023-2026')
        data_master = worksheet_master.get_all_values()

        df_master = pd.DataFrame(data_master[1:], columns=data_master[0])
        df_master = df_master.rename(columns={'User ID ': 'user_id'})
        df_master['user_id'] = df_master['user_id'].astype(str).str.strip()

        df_master = df_master[df_master['Batch'].str.contains('2026', na=False)].copy()
        df_master = df_master[~df_master['Persona'].isin(['NF', '#N/A']) & df_master['Persona'].notna()].copy()

        print(f"✓ Loaded {len(df_master)} rows from Master Data")
        master_data_available = True
    except Exception as e:
        print(f"⚠️  Could not load Master Data: {e}")
        master_data_available = False

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 3: WOW - Week-on-Week (Extended to W12)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "="*80)
    print("PROCESSING: WEEK-ON-WEEK (WOW) - W1→W12")
    print("="*80)

    df_wow = load_and_merge_data(11385, "WOW")

    # Extended WOW periods: W0 through W12
    wow_periods = ['w0', 'w1', 'w2', 'w3', 'w4', 'w5', 'w6', 'w7', 'w8', 'w9', 'w10']

    # Extended comparison periods: W2 through W12 (comparing to base W1)
    wow_comparison = ['w2', 'w3', 'w4', 'w5', 'w6', 'w7', 'w8', 'w9', 'w10']

    df_wow = calculate_cohort_retention(df_wow, wow_periods, 'w1', wow_comparison, 'WOW')
    print(f"✓ Calculated WOW retention (W1→W10), NaN for any week not yet reached")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 4: 15D - 15-Day Periods (Extended to P10)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "="*80)
    print("PROCESSING: 15-DAY PERIODS (15D) - 15D-1→15D-10")
    print("="*80)

    df_15d = load_and_merge_data(11386, "15-Day")

    # Get all available 15-day period columns
    p_columns = [col for col in df_15d.columns if col.startswith('p') and col.endswith('_latest_activity_date')]
    period_names_15d = [col.replace('_latest_activity_date', '') for col in p_columns]

    # Extended comparison periods: P1 through P9 (comparing to base P0, which is 15D-1)
    # This gives us 15D-1 → 15D-10
    p15d_comparison = ['p1', 'p2', 'p3', 'p4', 'p5', 'p6', 'p7', 'p8']

    df_15d = calculate_cohort_retention(df_15d, period_names_15d, 'p0', p15d_comparison, '15D')
    print(f"✓ Calculated 15-Day retention (15D-1→15D-10), NaN for any period not yet reached")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 5: MOM - Month-on-Month (Extended to M8)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "="*80)
    print("PROCESSING: MONTH-ON-MONTH (MOM) - M1→M8")
    print("="*80)

    df_mom = load_and_merge_data(11095, "Month-on-Month")

    # Get all available month columns
    m_columns = [col for col in df_mom.columns if col.startswith('m') and col.endswith('_latest_activity_date')]
    period_names_mom = [col.replace('_latest_activity_date', '') for col in m_columns]

    # Extended comparison periods: M1 through M7 (comparing to base M0, which is M1)
    # This gives us M1 → M8
    mom_comparison = ['m1', 'm2', 'm3', 'm4', 'm5', 'm6', 'm7']

    df_mom = calculate_cohort_retention(df_mom, period_names_mom, 'm0', mom_comparison, 'MOM')
    print(f"✓ Calculated Month-on-Month retention (M1→M8), NaN for any month not yet reached")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 6: Upload to Google Sheets (Student Level Only)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "="*80)
    print("UPLOADING TO GOOGLE SHEETS")
    print("="*80)

    sheet_id = '1OVxh7NkJ5hvbL2lhFH_YTRvt-Yxxqn3pLkJNSUz1lrI'
    sheet = gc.open_by_key(sheet_id)

    # ─── WOW ───
    print("\n☁️  Uploading WOW StudentLevel...")
    try:
        worksheet = sheet.worksheet("Cohort_WOW_StudentLevel_Extended")
        worksheet.clear()
        set_with_dataframe(worksheet, df_wow, include_index=False, include_column_header=True)
        print("  ✓ Cohort_WOW_StudentLevel_Extended")
    except:
        worksheet = sheet.add_worksheet("Cohort_WOW_StudentLevel_Extended", rows=5000, cols=150)
        set_with_dataframe(worksheet, df_wow, include_index=False, include_column_header=True)
        print("  ✓ Created Cohort_WOW_StudentLevel_Extended")

    # ─── 15D ───
    print("\n☁️  Uploading 15D StudentLevel...")
    try:
        worksheet = sheet.worksheet("Cohort_15D_StudentLevel_Extended")
        worksheet.clear()
        set_with_dataframe(worksheet, df_15d, include_index=False, include_column_header=True)
        print("  ✓ Cohort_15D_StudentLevel_Extended")
    except:
        worksheet = sheet.add_worksheet("Cohort_15D_StudentLevel_Extended", rows=5000, cols=150)
        set_with_dataframe(worksheet, df_15d, include_index=False, include_column_header=True)
        print("  ✓ Created Cohort_15D_StudentLevel_Extended")

    # ─── MOM ───
    print("\n☁️  Uploading MOM StudentLevel...")
    try:
        worksheet = sheet.worksheet("Cohort_MOM_StudentLevel_Extended")
        worksheet.clear()
        set_with_dataframe(worksheet, df_mom, include_index=False, include_column_header=True)
        print("  ✓ Cohort_MOM_StudentLevel_Extended")
    except:
        worksheet = sheet.add_worksheet("Cohort_MOM_StudentLevel_Extended", rows=5000, cols=150)
        set_with_dataframe(worksheet, df_mom, include_index=False, include_column_header=True)
        print("  ✓ Created Cohort_MOM_StudentLevel_Extended")

    # ──────────────────────────────────────────────────────────────────────
    # Cell 49
    # ──────────────────────────────────────────────────────────────────────
    import pandas as pd
    import numpy as np
    import gspread
    import requests
    from gspread_dataframe import set_with_dataframe


    def load_and_merge_data(metabase_card_id, data_type_name):
        """Load activity data + Groomers + Master Data"""

        print(f"📥 Loading {data_type_name} Data")

        # Load Activity Data from Metabase
        res = requests.post(
            f'https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/{metabase_card_id}/query/json',
            headers={
                'Content-Type': 'application/json',
                'X-Metabase-Session': token
            },
            timeout=3600
        )

        df_activity = pd.DataFrame(res.json())
        df_activity['user_id'] = df_activity['user_id'].astype(str).str.strip()
        print(f"  ✓ Loaded {len(df_activity)} rows")

        # Filter by approved students
        df_activity_filtered = df_activity[df_activity['user_id'].isin(approved_ids)].copy()

        # Merge with Groomers
        df_merged = df_activity_filtered.merge(
            df_groomers_clean[['user_id', 'Enrolled Status', 'Phase']],
            on='user_id',
            how='left'
        )

        # Merge with Master Data (dynamically)
        if master_data_available:
            available_master_cols = ['user_id']
            desired_cols = ['Persona', 'Age Bracket', 'Apti Bucket', 'CTC Bracket', "Learner's Brackets",
                       '12th Bucket', 'Placeability Bucket', 'Background', 'Financial Status Cleaned','Placeability Buckets',
                       'Employment Status', 'Batch', 'Batch Name','Grad CGPA',' Grad bin','Working ','Work ex bracket',
                'Age bracket','CTC bracket','Fin Bucket']
            for col in desired_cols:
                if col in df_master.columns:
                    available_master_cols.append(col)

            df_merged = df_merged.merge(
                df_master[available_master_cols],
                on='user_id',
                how='left'
            )

        return df_merged


    # ═══════════════════════════════════════════════════════════════════════════
    # HELPER FUNCTION: Calculate Rolling Base Cohort Retention
    # ═══════════════════════════════════════════════════════════════════════════

    def _periods_elapsed(df, period_type):
        """
        How many periods have actually started for each row's batch, based on
        batch_month_start vs today. Different period types use different
        definitions:
            WOW  -> 7-day blocks
            15D  -> 15-day blocks
            MOM  -> calendar-month difference (matches how the MOM activity
                    card itself computes month_index -- NOT a fixed 30-day
                    block)
        """
        batch_start = pd.to_datetime(df['batch_month_start'], errors='coerce')
        today = pd.Timestamp.now().normalize()

        if period_type == 'WOW':
            return ((today - batch_start).dt.days // 7)
        elif period_type == '15D':
            return ((today - batch_start).dt.days // 15)
        elif period_type == 'MOM':
            return (
                (today.year - batch_start.dt.year) * 12
                + (today.month - batch_start.dt.month)
            )
        else:
            raise ValueError(f"Unknown period_type: {period_type!r}")


    def _period_index(period_col: str) -> int:
        """Extracts the numeric index from a period name like 'w3', 'p12', 'm0'."""
        return int(''.join(ch for ch in period_col if ch.isdigit()))


    def calculate_rolling_base_cohort(df, period_columns, period_type):
        """
        Calculate rolling base cohort retention.
        Each period's inactive students are tracked to the NEXT period only.

        A period only gets a real inactive 0/1 flag once it has actually
        started for that batch -- otherwise it's NaN ("not yet due"), not
        "inactive". A brand-new batch that hasn't reached w6 or w7 yet
        shouldn't have every student marked inactive for those weeks; it just
        hasn't happened. This also flows through to still_inactive_X_to_Y:
        if EITHER period in the pair hasn't started yet, the result is NaN
        rather than a false 0/1.
        """
        if 'batch_month_start' not in df.columns:
            raise KeyError(
                "batch_month_start column not found -- required to determine "
                "which periods have actually elapsed for each batch."
            )

        periods_elapsed = _periods_elapsed(df, period_type)

        # Create inactivity flags for all periods -- NaN if not yet elapsed
        for col in period_columns:
            activity_col = f'{col}_latest_activity_date'
            if activity_col in df.columns:
                idx = _period_index(col)
                available = periods_elapsed >= idx
                df[f'inactive_{col}'] = np.where(
                    available,
                    df[activity_col].isna().astype(int),
                    np.nan
                )

        # For each consecutive pair of periods, calculate rolling retention.
        # NaN if either side of the pair hasn't happened yet.
        for i in range(len(period_columns) - 1):
            current_period = period_columns[i]
            next_period = period_columns[i + 1]

            current_valid = df[f'inactive_{current_period}'].notna()
            next_valid = df[f'inactive_{next_period}'].notna()
            both_valid = current_valid & next_valid

            # still_inactive_X_to_Y = 1 if inactive in BOTH current AND next period
            df[f'still_inactive_{current_period}_to_{next_period}'] = np.where(
                both_valid,
                (
                    (df[f'inactive_{current_period}'] == 1) &
                    (df[f'inactive_{next_period}'] == 1)
                ).astype(int),
                np.nan
            )

        return df


    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 1: Load Groomers and Master Data (Once)
    # ═══════════════════════════════════════════════════════════════════════════
    print("📥 STEP 1: Load Groomers Data")

    workbook_groomers = gc.open('Groomers')
    worksheet_groomers = workbook_groomers.worksheet('Groomers')
    data_groomers = worksheet_groomers.get_all_values()

    df_groomers = pd.DataFrame(data_groomers[1:], columns=data_groomers[0])
    df_groomers = df_groomers.rename(columns={'UserID': 'user_id'})
    df_groomers['user_id'] = df_groomers['user_id'].astype(str).str.strip()

    df_groomers_clean = df_groomers[
        (df_groomers['Enrolled Status'] != 'Refund Requested') &
        (df_groomers['Phase'] != 'Unavailable') &
        (df_groomers['Enrolled Status'] != 'DPD/Foreclosed')
    ].copy()

    approved_ids = df_groomers_clean['user_id'].unique().tolist()
    print(f"✓ Approved Students: {len(approved_ids)}")

    print("\n📥 STEP 2: Load Master Data")

    try:
        workbook_master = gc.open('DS Full program - All Intake 2026')
        worksheet_master = workbook_master.worksheet('Master Data 2023-2026')
        data_master = worksheet_master.get_all_values()

        df_master = pd.DataFrame(data_master[1:], columns=data_master[0])
        df_master = df_master.rename(columns={'User ID ': 'user_id'})
        df_master['user_id'] = df_master['user_id'].astype(str).str.strip()

        df_master = df_master[df_master['Batch'].str.contains('2026', na=False)].copy()
        df_master = df_master[~df_master['Persona'].isin(['NF', '#N/A']) & df_master['Persona'].notna()].copy()

        print(f"✓ Loaded {len(df_master)} rows from Master Data")
        master_data_available = True
    except Exception as e:
        print(f"⚠️  Could not load Master Data: {e}")
        master_data_available = False

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 3: WOW - Week-on-Week Rolling Base (W1→W2, W2→W3, ..., W11→W12)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "="*80)
    print("PROCESSING: WEEK-ON-WEEK (WOW) - ROLLING BASE")
    print("="*80)

    df_wow = load_and_merge_data(11385, "WOW")

    # WOW periods: W0 through W12
    wow_periods = ['w0', 'w1', 'w2', 'w3', 'w4', 'w5', 'w6', 'w7', 'w8', 'w9', 'w10']

    df_wow = calculate_rolling_base_cohort(df_wow, wow_periods, 'WOW')
    print(f"✓ Calculated WOW rolling base retention (W1→W2 through W11→W12), NaN for any week not yet reached")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 4: 15D - 15-Day Periods Rolling Base (15D-1→15D-2, ..., 15D-9→15D-10)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "="*80)
    print("PROCESSING: 15-DAY PERIODS (15D) - ROLLING BASE")
    print("="*80)

    df_15d = load_and_merge_data(11386, "15-Day")

    # Get all available 15-day period columns
    p_columns = [col for col in df_15d.columns if col.startswith('p') and col.endswith('_latest_activity_date')]
    period_names_15d = [col.replace('_latest_activity_date', '') for col in p_columns]

    df_15d = calculate_rolling_base_cohort(df_15d, period_names_15d, '15D')
    print(f"✓ Calculated 15-Day rolling base retention, NaN for any period not yet reached")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 5: MOM - Month-on-Month Rolling Base (M1→M2, M2→M3, ..., M7→M8)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "="*80)
    print("PROCESSING: MONTH-ON-MONTH (MOM) - ROLLING BASE")
    print("="*80)

    df_mom = load_and_merge_data(11095, "Month-on-Month")

    # Get all available month columns
    m_columns = [col for col in df_mom.columns if col.startswith('m') and col.endswith('_latest_activity_date')]
    period_names_mom = [col.replace('_latest_activity_date', '') for col in m_columns]

    df_mom = calculate_rolling_base_cohort(df_mom, period_names_mom, 'MOM')
    print(f"✓ Calculated Month-on-Month rolling base retention, NaN for any month not yet reached")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 6: Upload to Google Sheets (Student Level Only)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "="*80)
    print("UPLOADING TO GOOGLE SHEETS")
    print("="*80)

    sheet_id = '1OVxh7NkJ5hvbL2lhFH_YTRvt-Yxxqn3pLkJNSUz1lrI'
    sheet = gc.open_by_key(sheet_id)

    # ─── WOW ───
    print("\n☁️  Uploading WOW StudentLevel (Rolling Base)...")
    try:
        worksheet = sheet.worksheet("RollingBase_WOW_StudentLevel")
        worksheet.clear()
        set_with_dataframe(worksheet, df_wow, include_index=False, include_column_header=True)
        print("  ✓ RollingBase_WOW_StudentLevel")
    except:
        worksheet = sheet.add_worksheet("RollingBase_WOW_StudentLevel", rows=5000, cols=150)
        set_with_dataframe(worksheet, df_wow, include_index=False, include_column_header=True)
        print("  ✓ Created RollingBase_WOW_StudentLevel")

    # ─── 15D ───
    print("\n☁️  Uploading 15D StudentLevel (Rolling Base)...")
    try:
        worksheet = sheet.worksheet("RollingBase_15D_StudentLevel")
        worksheet.clear()
        set_with_dataframe(worksheet, df_15d, include_index=False, include_column_header=True)
        print("  ✓ RollingBase_15D_StudentLevel")
    except:
        worksheet = sheet.add_worksheet("RollingBase_15D_StudentLevel", rows=5000, cols=150)
        set_with_dataframe(worksheet, df_15d, include_index=False, include_column_header=True)
        print("  ✓ Created RollingBase_15D_StudentLevel")

    # ─── MOM ───
    print("\n☁️  Uploading MOM StudentLevel (Rolling Base)...")
    try:
        worksheet = sheet.worksheet("RollingBase_MOM_StudentLevel")
        worksheet.clear()
        set_with_dataframe(worksheet, df_mom, include_index=False, include_column_header=True)
        print("  ✓ RollingBase_MOM_StudentLevel")
    except:
        worksheet = sheet.add_worksheet("RollingBase_MOM_StudentLevel", rows=5000, cols=150)
        set_with_dataframe(worksheet, df_mom, include_index=False, include_column_header=True)
        print("  ✓ Created RollingBase_MOM_StudentLevel")

    # ──────────────────────────────────────────────────────────────────────
    # Cell 50
    # ──────────────────────────────────────────────────────────────────────
    import pandas as pd
    import numpy as np
    import requests
    from gspread_dataframe import set_with_dataframe

    # =====================================================================
    # CONFIG
    # =====================================================================

    METABASE_HOST = "https://metabase-lierhfgoeiwhr.newtonschool.co"
    CALLS_DNP_CARD_ID = 11623  # "Calls 15 Days + MoM"

    N_15DAY_WINDOWS = 16   # d15_1 .. d15_16
    N_MONTH_WINDOWS = 8    # m1   .. m8

    OUTPUT_SHEET_ID = "1OVxh7NkJ5hvbL2lhFH_YTRvt-Yxxqn3pLkJNSUz1lrI"
    OUTPUT_WORKSHEET_NAME = "Student-call-level-activity"


    def _parse_datetime_flexible(series: pd.Series) -> pd.Series:
        """Handles both ISO8601 (Metabase JSON) and 'Month DD, YYYY, HH:MM AM/PM' dates."""
        parsed = pd.to_datetime(series, format="ISO8601", errors="coerce")
        still_missing = parsed.isna() & series.notna()
        if still_missing.any():
            parsed.loc[still_missing] = pd.to_datetime(
                series[still_missing], format="%B %d, %Y, %I:%M %p", errors="coerce"
            )
        return parsed


    def _to_bool(s: pd.Series) -> pd.Series:
        """Metabase JSON hands back real bools for `_available` and ints for the
        COALESCE'd `_attempted`/`_connected` columns, but CSV/gspread round-trips can
        turn either into the strings 'true'/'false'. Handle all three shapes."""
        if s.dtype == bool:
            return s
        if pd.api.types.is_numeric_dtype(s):
            return s.fillna(0).astype(float).gt(0)
        return s.astype(str).str.strip().str.lower().isin({"true", "1", "t", "yes"})


    def build_student_level_dnp(df: pd.DataFrame) -> pd.DataFrame:
        """Turn raw card 11623 columns into per-window state flags.

        Four mutually exclusive states per window:

            not_due        available = 0                  -> all flags NaN
            not_attempted  available = 1, attempted = 0   -> DNP is NOT charged
            dnp            attempted = 1, connected = 0   -> SM called, student didn't pick
            reached        connected = 1

        The old definition was `dnp = available & ~connected`, which charged a DNP to
        every student the SM never dialled at all -- mashing student non-pickup
        together with SM coverage gaps. `_not_attempted` now surfaces that separately.

        `m{i}_connected` is no longer derived from `m{i}_latest_connected_date`; the
        SQL emits it directly, and the date column is carried through purely as
        supporting detail (real call timestamp, not a midnight-collapsed date).

        Flags are written as int/NaN so Sheets stores them as numbers and Looker
        Studio can SUM() them without TEXT-vs-BOOLEAN comparison errors.

        Every NON-window column the card emits (identifiers, gem_label, and the
        batch-level stats) is now passed through unchanged, instead of only the
        original three identifier columns -- that dropped `gem_label` and the five
        batch-stats columns silently before upload.
        """
        df = df.copy()
        df["user_id"] = df["user_id"].astype(str).str.strip()
        df["au_start_date"] = _parse_datetime_flexible(df["au_start_date"])

        windows = (
            [(f"d15_{i}", f"15D-{i}") for i in range(1, N_15DAY_WINDOWS + 1)]
            + [(f"m{i}", f"M{i}") for i in range(1, N_MONTH_WINDOWS + 1)]
        )

        # Build every column into a dict first, then concat once -- assigning ~120
        # columns one at a time onto `out` triggers pandas' fragmentation warning.
        cols = {}

        for src, win in windows:
            available = _to_bool(df[f"{src}_available"])
            attempted = _to_bool(df[f"{src}_attempted"]) & available
            connected = _to_bool(df[f"{src}_connected"]) & available

            cols[f"{win}_available"] = available.astype(int)
            cols[f"{win}_attempted"] = np.where(available, attempted.astype(int), np.nan)
            cols[f"{win}_reached"] = np.where(available, connected.astype(int), np.nan)

            # DNP is only defined where a call was actually placed.
            cols[f"{win}_dnp"] = np.where(attempted, (~connected).astype(int), np.nan)

            # The coverage gap, broken out so it stops hiding inside DNP.
            cols[f"{win}_not_attempted"] = np.where(available, (~attempted).astype(int), np.nan)

            # MoM windows keep the timestamp of the last connected call.
            date_col = f"{src}_latest_connected_date"
            if date_col in df.columns:
                cols[f"{win}_last_connected_at"] = _parse_datetime_flexible(df[date_col])

        # Carry through every non-window column the card emits (identifiers +
        # gem_label + batch-level stats), not just the original three. Guarded with
        # `in df.columns` so a future schema change just omits the column instead of
        # raising a KeyError.
        passthrough = ["user_id", "au_batch_name", "au_start_date", "gem_label",
                       "currently_enrolled", "refund_requested_students",
                       "course_cancellation", "initially_enrolled", "deferred"]
        passthrough = [c for c in passthrough if c in df.columns]

        out = pd.concat(
            [df[passthrough].reset_index(drop=True),
             pd.DataFrame(cols, index=df.index).reset_index(drop=True)],
            axis=1,
        )
        return out


    def load_and_merge_dnp_data(metabase_card_id, data_type_name):
        """Load calls DNP data + Groomers + Master Data (mirrors load_and_merge_data)"""

        print(f"📥 Loading {data_type_name} Data")

        res = requests.post(
            f"{METABASE_HOST}/api/card/{metabase_card_id}/query/json",
            headers={
                "Content-Type": "application/json",
                "X-Metabase-Session": token,
            },
            timeout=3600,
        )
        res.raise_for_status()

        df_calls_raw = pd.DataFrame(res.json())
        print(f"  ✓ Loaded {len(df_calls_raw)} rows")

        df_dnp = build_student_level_dnp(df_calls_raw)

        df_dnp_filtered = df_dnp[df_dnp["user_id"].isin(approved_ids)].copy()

        df_merged = df_dnp_filtered.merge(
            df_groomers_clean[["user_id", "Enrolled Status", "Phase"]],
            on="user_id",
            how="left",
        )

        if master_data_available:
            available_master_cols = ["user_id"]
            desired_cols = ['Persona', 'Age Bracket', 'Apti Bucket', 'CTC Bracket', "Learner's Brackets",
                       '12th Bucket', 'Placeability Bucket', 'Background', 'Financial Status Cleaned','Placeability Buckets',
                       'Employment Status', 'Batch', 'Batch Name','Grad CGPA',' Grad bin','Working ','Work ex bracket',
                'Age bracket','CTC bracket','Fin Bucket']
            for col in desired_cols:
                if col in df_master.columns:
                    available_master_cols.append(col)

            df_merged = df_merged.merge(
                df_master[available_master_cols].drop_duplicates(subset="user_id"),
                on="user_id",
                how="left",
            )

        return df_merged


    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 1: Load Groomers Data (Once)
    # ═══════════════════════════════════════════════════════════════════════════
    print("📥 STEP 1: Load Groomers Data")

    workbook_groomers = gc.open("Groomers")
    worksheet_groomers = workbook_groomers.worksheet("Groomers")
    data_groomers = worksheet_groomers.get_all_values()

    df_groomers = pd.DataFrame(data_groomers[1:], columns=data_groomers[0])
    df_groomers = df_groomers.rename(columns={"UserID": "user_id"})
    df_groomers["user_id"] = df_groomers["user_id"].astype(str).str.strip()

    df_groomers_clean = df_groomers[
        (df_groomers["Enrolled Status"] != "Refund Requested")
        & (df_groomers["Phase"] != "Unavailable")
        & (df_groomers["Enrolled Status"] != "DPD/Foreclosed")
    ].copy()

    approved_ids = df_groomers_clean["user_id"].unique().tolist()
    print(f"✓ Approved Students: {len(approved_ids)}")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 2: Load Master Data (Once)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n📥 STEP 2: Load Master Data")

    try:
        workbook_master = gc.open("DS Full program - All Intake 2026")
        worksheet_master = workbook_master.worksheet("Master Data 2023-2026")
        data_master = worksheet_master.get_all_values()

        df_master = pd.DataFrame(data_master[1:], columns=data_master[0])
        df_master = df_master.rename(columns={"User ID ": "user_id"})
        df_master["user_id"] = df_master["user_id"].astype(str).str.strip()

        # NOTE: unlike the activity script, DNP spans multiple intake years
        # (not just 2026), so no 'contains 2026' filter is applied here.
        df_master = df_master[~df_master["Persona"].isin(["NF", "#N/A"]) & df_master["Persona"].notna()].copy()

        print(f"✓ Loaded {len(df_master)} rows from Master Data")
        master_data_available = True
    except Exception as e:
        print(f"⚠️  Could not load Master Data: {e}")
        master_data_available = False

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 3: Calls DNP (15-Day + Month-on-Month, from card 11623)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "=" * 80)
    print("PROCESSING: CALLS DNP (15-DAY + MONTH-ON-MONTH)")
    print("=" * 80)

    df_dnp = load_and_merge_dnp_data(CALLS_DNP_CARD_ID, "Calls DNP (15D + MoM)")
    print(f"✓ Calculated student-level DNP flags for {len(df_dnp)} approved students")

    # Quick sanity read on the corrected definition
    for win in ["15D-1", "M1"]:
        avail = df_dnp[f"{win}_available"].sum()
        att = df_dnp[f"{win}_attempted"].sum()
        dnp = df_dnp[f"{win}_dnp"].sum()
        noatt = df_dnp[f"{win}_not_attempted"].sum()
        print(f"  {win}: available={avail:.0f}  attempted={att:.0f}  "
              f"dnp={dnp:.0f} ({dnp / att:.1%} of attempted)  never_dialled={noatt:.0f}")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 4: Upload to Google Sheets (Student Level Only)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "=" * 80)
    print("UPLOADING TO GOOGLE SHEETS")
    print("=" * 80)

    sheet = gc.open_by_key(OUTPUT_SHEET_ID)

    print(f"\n☁️  Uploading {OUTPUT_WORKSHEET_NAME}...")
    try:
        worksheet = sheet.worksheet(OUTPUT_WORKSHEET_NAME)
        worksheet.clear()
        set_with_dataframe(worksheet, df_dnp, include_index=False, include_column_header=True)
        print(f"  ✓ {OUTPUT_WORKSHEET_NAME}")
    except Exception:
        worksheet = sheet.add_worksheet(OUTPUT_WORKSHEET_NAME, rows=5000, cols=250)
        set_with_dataframe(worksheet, df_dnp, include_index=False, include_column_header=True)
        print(f"  ✓ Created {OUTPUT_WORKSHEET_NAME}")

    # ──────────────────────────────────────────────────────────────────────
    # Cell 51
    # ──────────────────────────────────────────────────────────────────────
    import pandas as pd
    import numpy as np
    import requests
    from gspread_dataframe import set_with_dataframe

    # =====================================================================
    # CONFIG
    # =====================================================================

    METABASE_HOST = "https://metabase-lierhfgoeiwhr.newtonschool.co"

    # Metabase question: .../question/11624-student-inactive-call-dnp
    COMBINED_INACTIVE_DNP_CARD_ID = 11624

    N_15DAY_WINDOWS = 16  # d15_1 .. d15_16

    OUTPUT_SHEET_ID = "1OVxh7NkJ5hvbL2lhFH_YTRvt-Yxxqn3pLkJNSUz1lrI"
    STUDENT_LEVEL_WORKSHEET = "Student-inactive-and-dnp"
    BATCH_SUMMARY_WORKSHEET = "BatchSummary-inactive-and-dnp-15D"

    # Which combined flag the batch summary reports. One of:
    #   "inactive_and_dnp"           -- strict: called, didn't pick, inactive
    #                                   (denominator = available AND attempted)
    #   "inactive_and_not_attempted" -- coverage gap: never dialled, inactive
    #                                   (denominator = available)
    #   "inactive_and_unreached"     -- old definition: not connected, inactive
    #                                   (denominator = available)
    SUMMARY_METRIC = "inactive_and_dnp"

    _SUMMARY_DENOMINATOR = {
        "inactive_and_dnp": "attempted",
        "inactive_and_not_attempted": "available",
        "inactive_and_unreached": "available",
    }


    def _parse_datetime_flexible(series: pd.Series) -> pd.Series:
        parsed = pd.to_datetime(series, format="ISO8601", errors="coerce")
        still_missing = parsed.isna() & series.notna()
        if still_missing.any():
            parsed.loc[still_missing] = pd.to_datetime(
                series[still_missing], format="%B %d, %Y, %I:%M %p", errors="coerce"
            )
        return parsed


    def _to_bool(s: pd.Series) -> pd.Series:
        """Metabase JSON returns real bools for `_available` and ints for the
        COALESCE'd flags, but CSV/gspread round-trips can turn either into the
        strings 'true'/'false'. Handle all three shapes."""
        if s.dtype == bool:
            return s
        if pd.api.types.is_numeric_dtype(s):
            return s.fillna(0).astype(float).gt(0)
        return s.astype(str).str.strip().str.lower().isin({"true", "1", "t", "yes"})


    def build_student_level(df: pd.DataFrame) -> pd.DataFrame:
        """Normalise the combined card's raw output into clean per-window flags.

        DNP means "we called and they did not pick". A student the SM never dialled
        cannot be DNP -- that's a coverage gap, and it gets its own flag rather than
        being folded into the DNP number. Three combined flags per window:

            inactive_and_dnp            attempted & ~connected & ~active
                                        NaN where not available OR not attempted
            inactive_and_not_attempted  ~attempted & ~active     (coverage gap)
            inactive_and_unreached      ~connected & ~active     (old definition)

        The SQL already emits all three as int/NULL; this function keeps the NULL ->
        NaN gating explicit on the Python side too, so the columns stay correct even
        if the card is ever re-run with a different availability rule.

        Every NON-window column the card emits (identifiers, gem_label, and the
        batch-level stats) is now passed through unchanged, instead of only the
        original three identifier columns -- that dropped `gem_label` and the five
        batch-stats columns silently before upload.
        """
        df = df.copy()
        df["user_id"] = df["user_id"].astype(str).str.strip()
        df["au_start_date"] = _parse_datetime_flexible(df["au_start_date"])

        cols = {}
        for i in range(1, N_15DAY_WINDOWS + 1):
            win = f"15D-{i}"

            available = _to_bool(df[f"d15_{i}_available"])
            attempted = _to_bool(df[f"d15_{i}_attempted"]) & available
            connected = _to_bool(df[f"d15_{i}_connected"]) & available
            active = _to_bool(df[f"d15_{i}_active"]) & available

            cols[f"{win}_available"] = available.astype(int)
            cols[f"{win}_calls_attempted"] = np.where(available, attempted.astype(int), np.nan)
            cols[f"{win}_calls_connected"] = np.where(available, connected.astype(int), np.nan)
            cols[f"{win}_system_active"] = np.where(available, active.astype(int), np.nan)

            # Strict DNP: only defined where a call was actually placed.
            cols[f"{win}_inactive_and_dnp"] = np.where(
                attempted, (~connected & ~active).astype(int), np.nan
            )
            # Coverage gap: inactive student the SM never dialled.
            cols[f"{win}_inactive_and_not_attempted"] = np.where(
                available, (~attempted & ~active).astype(int), np.nan
            )
            # Old definition, kept so existing charts don't break.
            cols[f"{win}_inactive_and_unreached"] = np.where(
                available, (~connected & ~active).astype(int), np.nan
            )

        # Carry through every non-window column the card emits (identifiers +
        # gem_label + batch-level stats), not just the original three. Guarded with
        # `in df.columns` so a card that doesn't emit one of these just omits it
        # instead of raising a KeyError.
        passthrough = ["user_id", "au_batch_name", "au_start_date", "gem_label",
                       "currently_enrolled", "refund_requested_students",
                       "course_cancellation", "initially_enrolled", "deferred"]
        passthrough = [c for c in passthrough if c in df.columns]

        # Build into a dict and concat once -- assigning ~110 columns one at a time
        # onto a growing frame triggers pandas' fragmentation warning.
        out = pd.concat(
            [df[passthrough].reset_index(drop=True),
             pd.DataFrame(cols, index=df.index).reset_index(drop=True)],
            axis=1,
        )
        return out


    def load_and_merge_combined_data(metabase_card_id, data_type_name):
        """Load combined inactive+DNP data + Groomers + Master Data."""

        print(f"📥 Loading {data_type_name} Data")

        res = requests.post(
            f"{METABASE_HOST}/api/card/{metabase_card_id}/query/json",
            headers={"Content-Type": "application/json", "X-Metabase-Session": token},
            timeout=3600,
        )
        res.raise_for_status()

        df_raw = pd.DataFrame(res.json())
        print(f"  ✓ Loaded {len(df_raw)} rows")

        # Defensive: the `enrolled` CTE now SELECTs DISTINCT, so this should be a
        # no-op. Kept in case a student maps to two different au_batch_names.
        n_before = len(df_raw)
        df_raw = df_raw.drop_duplicates(subset=["user_id", "au_batch_name"])
        n_dropped = n_before - len(df_raw)
        if n_dropped > 0:
            print(f"  ⚠️  Dropped {n_dropped} exact duplicate (user_id, au_batch_name) rows from the raw card output")

        df_combined = build_student_level(df_raw)

        df_filtered = df_combined[df_combined["user_id"].isin(approved_ids)].copy()

        n_groomers_dupes = df_groomers_clean["user_id"].duplicated().sum()
        if n_groomers_dupes > 0:
            print(f"  ⚠️  Groomers sheet has {n_groomers_dupes} duplicate user_id rows -- "
                  f"deduplicating before merge to prevent row fan-out")

        df_merged = df_filtered.merge(
            df_groomers_clean[["user_id", "Enrolled Status", "Phase"]].drop_duplicates(subset="user_id"),
            on="user_id",
            how="left",
        )

        if master_data_available:
            available_master_cols = ["user_id"]
            desired_cols = [
                'Persona', 'Age Bracket', 'Apti Bucket', 'CTC Bracket', "Learner's Brackets",
                       '12th Bucket', 'Placeability Bucket', 'Background', 'Financial Status Cleaned','Placeability Buckets',
                       'Employment Status', 'Batch', 'Batch Name','Grad CGPA',' Grad bin','Working ','Work ex bracket',
                'Age bracket','CTC bracket','Fin Bucket'
            ]
            for col in desired_cols:
                if col in df_master.columns:
                    available_master_cols.append(col)

            df_merged = df_merged.merge(
                df_master[available_master_cols].drop_duplicates(subset="user_id"),
                on="user_id",
                how="left",
            )

        dup_pairs = df_merged.duplicated(subset=["user_id", "au_batch_name"]).sum()
        if dup_pairs > 0:
            print(f"  ⚠️  {dup_pairs} rows still share an identical (user_id, au_batch_name) pair "
                  f"after all merges -- investigate further, this shouldn't happen")
        else:
            print(f"  ✓ No duplicate (user_id, au_batch_name) rows remain after merging")

        return df_merged


    def _cohort_label(dt) -> str:
        if pd.isna(dt):
            return "Unknown"
        return dt.strftime("%b %Y")


    def summarize_combined(student_level: pd.DataFrame, window_prefixes: list,
                           metric: str = SUMMARY_METRIC) -> pd.DataFrame:
        """
        Batch x window table: Batch | Batch count | 15D-1 | 15D-2 | ...

        Percent denominator depends on the metric:
          inactive_and_dnp            -> share of ATTEMPTED students (you can only
                                         DNP if you were called)
          inactive_and_not_attempted  -> share of AVAILABLE students
          inactive_and_unreached      -> share of AVAILABLE students
        """
        if metric not in _SUMMARY_DENOMINATOR:
            raise ValueError(f"SUMMARY_METRIC must be one of {list(_SUMMARY_DENOMINATOR)}")
        denom_kind = _SUMMARY_DENOMINATOR[metric]

        sl = student_level.copy()
        sl["cohort"] = sl["au_start_date"].apply(_cohort_label)
        sl["_sort"] = sl["au_start_date"].dt.to_period("M")

        rows = []
        for (cohort, sort_key), grp in sl.groupby(["cohort", "_sort"]):
            row = {"Batch": cohort, "Batch count": len(grp), "_sort": sort_key}
            for win in window_prefixes:
                if denom_kind == "attempted":
                    mask = grp[f"{win}_calls_attempted"].fillna(0).astype(bool)
                else:
                    mask = grp[f"{win}_available"].astype(bool)
                flag = grp[f"{win}_{metric}"]
                row[win] = round(flag[mask].mean() * 100, 1) if mask.sum() > 0 else None
            rows.append(row)

        result = pd.DataFrame(rows).sort_values("_sort").drop(columns="_sort")
        return result.reset_index(drop=True)


    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 1: Load Groomers Data (Once)
    # ═══════════════════════════════════════════════════════════════════════════
    print("📥 STEP 1: Load Groomers Data")

    workbook_groomers = gc.open("Groomers")
    worksheet_groomers = workbook_groomers.worksheet("Groomers")
    data_groomers = worksheet_groomers.get_all_values()

    df_groomers = pd.DataFrame(data_groomers[1:], columns=data_groomers[0])
    df_groomers = df_groomers.rename(columns={"UserID": "user_id"})
    df_groomers["user_id"] = df_groomers["user_id"].astype(str).str.strip()

    df_groomers_clean = df_groomers[
        (df_groomers["Enrolled Status"] != "Refund Requested")
        & (df_groomers["Phase"] != "Unavailable")
        & (df_groomers["Enrolled Status"] != "DPD/Foreclosed")
    ].copy()

    approved_ids = df_groomers_clean["user_id"].unique().tolist()
    print(f"✓ Approved Students: {len(approved_ids)}")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 2: Load Master Data (Once)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n📥 STEP 2: Load Master Data")

    try:
        workbook_master = gc.open("DS Full program - All Intake 2026")
        worksheet_master = workbook_master.worksheet("Master Data 2023-2026")
        data_master = worksheet_master.get_all_values()

        df_master = pd.DataFrame(data_master[1:], columns=data_master[0])
        df_master = df_master.rename(columns={"User ID ": "user_id"})
        df_master["user_id"] = df_master["user_id"].astype(str).str.strip()
        df_master = df_master[~df_master["Persona"].isin(["NF", "#N/A"]) & df_master["Persona"].notna()].copy()

        print(f"✓ Loaded {len(df_master)} rows from Master Data")
        master_data_available = True
    except Exception as e:
        print(f"⚠️  Could not load Master Data: {e}")
        master_data_available = False

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 3: Combined "System Inactive AND DNP" (15-Day)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "=" * 80)
    print("PROCESSING: SYSTEM INACTIVE AND DNP (15-DAY)")
    print("=" * 80)

    if COMBINED_INACTIVE_DNP_CARD_ID is None:
        raise SystemExit(
            "Set COMBINED_INACTIVE_DNP_CARD_ID once you've saved "
            "combined_inactive_dnp_card_11624.sql as a Metabase card."
        )

    df_combined = load_and_merge_combined_data(COMBINED_INACTIVE_DNP_CARD_ID, "System Inactive AND DNP")
    print(f"✓ Calculated combined flags for {len(df_combined)} approved students")

    # Sanity read on the corrected definition -- if never_dialled is large, that's
    # the population the old inactive_and_dnp flag was quietly counting as DNP.
    for win in ["15D-1", "15D-2"]:
        avail = df_combined[f"{win}_available"].sum()
        att = df_combined[f"{win}_calls_attempted"].sum()
        dnp = df_combined[f"{win}_inactive_and_dnp"].sum()
        gap = df_combined[f"{win}_inactive_and_not_attempted"].sum()
        old = df_combined[f"{win}_inactive_and_unreached"].sum()
        print(f"  {win}: available={avail:.0f}  attempted={att:.0f}  "
              f"inactive+dnp={dnp:.0f}  inactive+never_dialled={gap:.0f}  "
              f"(old flag counted {old:.0f})")

    window_cols = [f"15D-{i}" for i in range(1, N_15DAY_WINDOWS + 1)]
    batch_summary = summarize_combined(df_combined, window_cols, metric=SUMMARY_METRIC)
    print(f"✓ Batch summary built on '{SUMMARY_METRIC}' "
          f"(denominator: {_SUMMARY_DENOMINATOR[SUMMARY_METRIC]})")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 4: Upload to Google Sheets (Student Level + Batch Summary)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "=" * 80)
    print("UPLOADING TO GOOGLE SHEETS")
    print("=" * 80)

    sheet = gc.open_by_key(OUTPUT_SHEET_ID)

    print(f"\n☁️  Uploading {STUDENT_LEVEL_WORKSHEET}...")
    try:
        worksheet = sheet.worksheet(STUDENT_LEVEL_WORKSHEET)
        worksheet.clear()
        set_with_dataframe(worksheet, df_combined, include_index=False, include_column_header=True)
        print(f"  ✓ {STUDENT_LEVEL_WORKSHEET}")
    except Exception:
        worksheet = sheet.add_worksheet(STUDENT_LEVEL_WORKSHEET, rows=5000, cols=250)
        set_with_dataframe(worksheet, df_combined, include_index=False, include_column_header=True)
        print(f"  ✓ Created {STUDENT_LEVEL_WORKSHEET}")

    print(f"\n☁️  Uploading {BATCH_SUMMARY_WORKSHEET}...")
    try:
        worksheet = sheet.worksheet(BATCH_SUMMARY_WORKSHEET)
        worksheet.clear()
        set_with_dataframe(worksheet, batch_summary, include_index=False, include_column_header=True)
        print(f"  ✓ {BATCH_SUMMARY_WORKSHEET}")
    except Exception:
        worksheet = sheet.add_worksheet(BATCH_SUMMARY_WORKSHEET, rows=200, cols=20)
        set_with_dataframe(worksheet, batch_summary, include_index=False, include_column_header=True)
        print(f"  ✓ Created {BATCH_SUMMARY_WORKSHEET}")

    # ──────────────────────────────────────────────────────────────────────
    # Cell 52
    # ──────────────────────────────────────────────────────────────────────
    import pandas as pd
    import numpy as np
    import requests
    from gspread_dataframe import set_with_dataframe

    # =====================================================================
    # CONFIG
    # =====================================================================

    METABASE_HOST = "https://metabase-lierhfgoeiwhr.newtonschool.co"
    WOW_ACTIVITY_CARD_ID = 11629  # "AllActivities WOW"

    OUTPUT_SHEET_ID = "1OVxh7NkJ5hvbL2lhFH_YTRvt-Yxxqn3pLkJNSUz1lrI"  # <-- update if this should target a different sheet
    STUDENT_LEVEL_WORKSHEET = "WOW-Activity-Mix-StudentLevel"


    def _parse_datetime_flexible(series: pd.Series) -> pd.Series:
        parsed = pd.to_datetime(series, format="ISO8601", errors="coerce")
        still_missing = parsed.isna() & series.notna()
        if still_missing.any():
            parsed.loc[still_missing] = pd.to_datetime(
                series[still_missing], format="%B %d, %Y, %I:%M %p", errors="coerce"
            )
        return parsed


    def load_and_merge_wow_data(metabase_card_id, data_type_name):
        """Load WOW activity-mix data + Groomers + Master Data."""

        print(f"📥 Loading {data_type_name} Data")

        res = requests.post(
            f"{METABASE_HOST}/api/card/{metabase_card_id}/query/json",
            headers={"Content-Type": "application/json", "X-Metabase-Session": token},
            timeout=3600,
        )
        res.raise_for_status()

        df_raw = pd.DataFrame(res.json())
        print(f"  ✓ Loaded {len(df_raw)} rows")

        df_raw["user_id"] = df_raw["user_id"].astype(str).str.strip()
        if "batch_month_start" in df_raw.columns:
            df_raw["batch_month_start"] = _parse_datetime_flexible(df_raw["batch_month_start"])

        # Normalise the wN_* activity flags to real 0/1 ints (in case they
        # arrive as strings/booleans depending on the export path)
        flag_cols = [c for c in df_raw.columns if c.startswith("w") and "_" in c]
        for col in flag_cols:
            df_raw[col] = pd.to_numeric(df_raw[col], errors="coerce").fillna(0).astype(int)


        if "batch_month_start" in df_raw.columns:
            today = pd.Timestamp.now().normalize()
            weeks_elapsed = (today - df_raw["batch_month_start"]).dt.days // 7

            # Group the flag columns by their week number (w3_ta, w3_mentor, ... -> week 3)
            weeks_present = sorted({int(c.split("_")[0][1:]) for c in flag_cols})
            for week_num in weeks_present:
                week_cols = [c for c in flag_cols if c.startswith(f"w{week_num}_")]
                available = weeks_elapsed >= week_num
                for col in week_cols:
                    df_raw[col] = np.where(available, df_raw[col], np.nan)

            n_not_yet_due = int((weeks_elapsed < weeks_present[-1]).sum()) if weeks_present else 0
            print(f"  ✓ Blanked out not-yet-due weeks per student (e.g. {n_not_yet_due} rows "
                  f"haven't reached week {weeks_present[-1] if weeks_present else '?'} yet)")
        else:
            print("  ⚠️  No batch_month_start column found -- cannot determine which weeks "
                  "have actually elapsed; all weeks left as-is (may include not-yet-due weeks marked 0)")

        # Filter by approved students
        df_filtered = df_raw[df_raw["user_id"].isin(approved_ids)].copy()

        # Merge with Groomers (deduplicated on user_id to prevent row fan-out
        # if the Groomers sheet has more than one row for the same student)
        df_merged = df_filtered.merge(
            df_groomers_clean[["user_id", "Enrolled Status", "Phase"]].drop_duplicates(subset="user_id"),
            on="user_id",
            how="left",
        )

        # Merge with Master Data (dynamically)
        if master_data_available:
            available_master_cols = ["user_id"]
            desired_cols = [
                'Persona', 'Age Bracket', 'Apti Bucket', 'CTC Bracket', "Learner's Brackets",
                       '12th Bucket', 'Placeability Bucket', 'Background', 'Financial Status Cleaned','Placeability Buckets',
                       'Employment Status', 'Batch', 'Batch Name','Grad CGPA',' Grad bin','Working ','Work ex bracket',
                'Age bracket','CTC bracket','Fin Bucket'
            ]
            for col in desired_cols:
                if col in df_master.columns:
                    available_master_cols.append(col)

            df_merged = df_merged.merge(
                df_master[available_master_cols].drop_duplicates(subset="user_id"),
                on="user_id",
                how="left",
            )

        return df_merged


    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 1: Load Groomers Data (Once)
    # ═══════════════════════════════════════════════════════════════════════════
    print("📥 STEP 1: Load Groomers Data")

    workbook_groomers = gc.open("Groomers")
    worksheet_groomers = workbook_groomers.worksheet("Groomers")
    data_groomers = worksheet_groomers.get_all_values()

    df_groomers = pd.DataFrame(data_groomers[1:], columns=data_groomers[0])
    df_groomers = df_groomers.rename(columns={"UserID": "user_id"})
    df_groomers["user_id"] = df_groomers["user_id"].astype(str).str.strip()

    df_groomers_clean = df_groomers[
        (df_groomers["Enrolled Status"] != "Refund Requested")
        & (df_groomers["Phase"] != "Unavailable")
        & (df_groomers["Enrolled Status"] != "DPD/Foreclosed")
    ].copy()

    approved_ids = df_groomers_clean["user_id"].unique().tolist()
    print(f"✓ Approved Students: {len(approved_ids)}")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 2: Load Master Data (Once)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n📥 STEP 2: Load Master Data")

    try:
        workbook_master = gc.open("DS Full program - All Intake 2026")
        worksheet_master = workbook_master.worksheet("Master Data 2023-2026")
        data_master = worksheet_master.get_all_values()

        df_master = pd.DataFrame(data_master[1:], columns=data_master[0])
        df_master = df_master.rename(columns={"User ID ": "user_id"})
        df_master["user_id"] = df_master["user_id"].astype(str).str.strip()
        df_master = df_master[~df_master["Persona"].isin(["NF", "#N/A"]) & df_master["Persona"].notna()].copy()

        print(f"✓ Loaded {len(df_master)} rows from Master Data")
        master_data_available = True
    except Exception as e:
        print(f"⚠️  Could not load Master Data: {e}")
        master_data_available = False

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 3: WOW Activity Mix (from card 11629)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "=" * 80)
    print("PROCESSING: WOW ACTIVITY MIX")
    print("=" * 80)

    df_wow = load_and_merge_wow_data(WOW_ACTIVITY_CARD_ID, "WOW Activity Mix")
    print(f"✓ Merged WOW activity mix for {len(df_wow)} approved students")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 4: Upload to Google Sheets (Student Level)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "=" * 80)
    print("UPLOADING TO GOOGLE SHEETS")
    print("=" * 80)

    sheet = gc.open_by_key(OUTPUT_SHEET_ID)

    print(f"\n☁️  Uploading {STUDENT_LEVEL_WORKSHEET}...")
    try:
        worksheet = sheet.worksheet(STUDENT_LEVEL_WORKSHEET)
        worksheet.clear()
        set_with_dataframe(worksheet, df_wow, include_index=False, include_column_header=True)
        print(f"  ✓ {STUDENT_LEVEL_WORKSHEET}")
    except Exception:
        worksheet = sheet.add_worksheet(STUDENT_LEVEL_WORKSHEET, rows=5000, cols=150)
        set_with_dataframe(worksheet, df_wow, include_index=False, include_column_header=True)
        print(f"  ✓ Created {STUDENT_LEVEL_WORKSHEET}")

    # ──────────────────────────────────────────────────────────────────────
    # Cell 53
    # ──────────────────────────────────────────────────────────────────────
    import re
    import pandas as pd
    import numpy as np
    import requests
    from gspread_dataframe import set_with_dataframe

    # =====================================================================
    # CONFIG
    # =====================================================================

    METABASE_HOST = "https://metabase-lierhfgoeiwhr.newtonschool.co"
    STREAK_CARD_ID = 11631  # "Consecutive Days 7 15 30"

    OUTPUT_SHEET_ID = "1OVxh7NkJ5hvbL2lhFH_YTRvt-Yxxqn3pLkJNSUz1lrI"  # <-- update if this should target a different sheet
    STUDENT_LEVEL_WORKSHEET = "Streak-7-15-30-StudentLevel"

    # Period length in days for each granularity prefix, matching the SQL's
    # own definition EXACTLY:
    #   w -> 7-day blocks   (12 periods, w0..w11)
    #   p -> 15-day blocks  (16 periods, p0..p15)
    #   m -> 30-day blocks  (8 periods, m0..m7) -- a FIXED day-count block here,
    #        NOT a calendar-month difference like the "MOM" period type used
    #        in the separate WOW/15D/MOM activity retention scripts. Those are
    #        two different definitions of "month" across different cards --
    #        mixing them up would silently miscalculate elapsed periods.
    GRANULARITY_DAYS = {"w": 7, "p": 15, "m": 30}


    def _parse_datetime_flexible(series: pd.Series) -> pd.Series:
        parsed = pd.to_datetime(series, format="ISO8601", errors="coerce")
        still_missing = parsed.isna() & series.notna()
        if still_missing.any():
            parsed.loc[still_missing] = pd.to_datetime(
                series[still_missing], format="%B %d, %Y, %I:%M %p", errors="coerce"
            )
        return parsed


    def load_and_merge_streak_data(metabase_card_id, data_type_name):
        """Load 7/15/30-day streak data + Groomers + Master Data."""

        print(f"📥 Loading {data_type_name} Data")

        res = requests.post(
            f"{METABASE_HOST}/api/card/{metabase_card_id}/query/json",
            headers={"Content-Type": "application/json", "X-Metabase-Session": token},
            timeout=3600,
        )
        res.raise_for_status()

        df_raw = pd.DataFrame(res.json())
        print(f"  ✓ Loaded {len(df_raw)} rows")

        df_raw["user_id"] = df_raw["user_id"].astype(str).str.strip()
        if "batch_month_start" in df_raw.columns:
            df_raw["batch_month_start"] = _parse_datetime_flexible(df_raw["batch_month_start"])

        # Normalise the w*/p*/m*_streak_active flags to clean 0/1 ints
        flag_cols = [c for c in df_raw.columns if c.endswith("_streak_active")]
        for col in flag_cols:
            df_raw[col] = pd.to_numeric(df_raw[col], errors="coerce").fillna(0).astype(int)

        # ===== NOT-YET-DUE FIX =====
        # The SQL has no "available" flag -- every {prefix}{i}_streak_active
        # column is MAX(CASE WHEN period_index=i THEN 1 ELSE 0 END), which
        # defaults to 0 whether the period genuinely had no qualifying streak
        # OR simply hasn't started yet for that batch. Without this fix, a
        # brand-new batch shows every future period as "0" (no streak) for
        # every student -- indistinguishable from a real negative signal.
        # We compute periods_elapsed per granularity (using each one's own day
        # length, matching the SQL exactly) from batch_month_start, and blank
        # out (NaN) any period that hasn't started yet.
        if "batch_month_start" in df_raw.columns:
            today = pd.Timestamp.now().normalize()
            days_since_start = (today - df_raw["batch_month_start"]).dt.days

            pattern = re.compile(r"^([wpm])(\d+)_streak_active$")
            parsed = [(c, *pattern.match(c).groups()) for c in flag_cols if pattern.match(c)]

            for prefix, period_len in GRANULARITY_DAYS.items():
                periods_elapsed = days_since_start // period_len
                cols_this_granularity = [c for c, p, idx in parsed if p == prefix]
                for col in cols_this_granularity:
                    idx = int(pattern.match(col).group(2))
                    available = periods_elapsed >= idx
                    df_raw[col] = np.where(available, df_raw[col], np.nan)

            max_w = max((int(idx) for c, p, idx in parsed if p == "w"), default=None)
            print(f"  ✓ Blanked out not-yet-due periods per student across all three granularities "
                  f"(7-day, 15-day, 30-day-block)")
        else:
            print("  ⚠️  No batch_month_start column found -- cannot determine which periods "
                  "have actually elapsed; all periods left as-is (may include not-yet-due periods marked 0)")

        # Filter by approved students
        df_filtered = df_raw[df_raw["user_id"].isin(approved_ids)].copy()

        # Merge with Groomers (deduplicated on user_id to prevent row fan-out
        # if the Groomers sheet has more than one row for the same student)
        df_merged = df_filtered.merge(
            df_groomers_clean[["user_id", "Enrolled Status", "Phase"]].drop_duplicates(subset="user_id"),
            on="user_id",
            how="left",
        )

        # Merge with Master Data (dynamically)
        if master_data_available:
            available_master_cols = ["user_id"]
            desired_cols = [
                'Persona', 'Age Bracket', 'Apti Bucket', 'CTC Bracket', "Learner's Brackets",
                       '12th Bucket', 'Placeability Bucket', 'Background', 'Financial Status Cleaned','Placeability Buckets',
                       'Employment Status', 'Batch', 'Batch Name','Grad CGPA',' Grad bin','Working ','Work ex bracket',
                'Age bracket','CTC bracket','Fin Bucket'
            ]
            for col in desired_cols:
                if col in df_master.columns:
                    available_master_cols.append(col)

            df_merged = df_merged.merge(
                df_master[available_master_cols].drop_duplicates(subset="user_id"),
                on="user_id",
                how="left",
            )

        return df_merged


    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 1: Load Groomers Data (Once)
    # ═══════════════════════════════════════════════════════════════════════════
    print("📥 STEP 1: Load Groomers Data")

    workbook_groomers = gc.open("Groomers")
    worksheet_groomers = workbook_groomers.worksheet("Groomers")
    data_groomers = worksheet_groomers.get_all_values()

    df_groomers = pd.DataFrame(data_groomers[1:], columns=data_groomers[0])
    df_groomers = df_groomers.rename(columns={"UserID": "user_id"})
    df_groomers["user_id"] = df_groomers["user_id"].astype(str).str.strip()

    df_groomers_clean = df_groomers[
        (df_groomers["Enrolled Status"] != "Refund Requested")
        & (df_groomers["Phase"] != "Unavailable")
        & (df_groomers["Enrolled Status"] != "DPD/Foreclosed")
    ].copy()

    approved_ids = df_groomers_clean["user_id"].unique().tolist()
    print(f"✓ Approved Students: {len(approved_ids)}")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 2: Load Master Data (Once)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n📥 STEP 2: Load Master Data")

    try:
        workbook_master = gc.open("DS Full program - All Intake 2026")
        worksheet_master = workbook_master.worksheet("Master Data 2023-2026")
        data_master = worksheet_master.get_all_values()

        df_master = pd.DataFrame(data_master[1:], columns=data_master[0])
        df_master = df_master.rename(columns={"User ID ": "user_id"})
        df_master["user_id"] = df_master["user_id"].astype(str).str.strip()
        df_master = df_master[~df_master["Persona"].isin(["NF", "#N/A"]) & df_master["Persona"].notna()].copy()

        print(f"✓ Loaded {len(df_master)} rows from Master Data")
        master_data_available = True
    except Exception as e:
        print(f"⚠️  Could not load Master Data: {e}")
        master_data_available = False

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 3: Rolling Consecutive-Day Streaks (7/15/30-day, from card 11631)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "=" * 80)
    print("PROCESSING: ROLLING CONSECUTIVE-DAY STREAKS (7 / 15 / 30)")
    print("=" * 80)

    df_streaks = load_and_merge_streak_data(STREAK_CARD_ID, "Consecutive-Day Streaks")
    print(f"✓ Merged streak flags for {len(df_streaks)} approved students")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 4: Upload to Google Sheets (Student Level)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "=" * 80)
    print("UPLOADING TO GOOGLE SHEETS")
    print("=" * 80)

    sheet = gc.open_by_key(OUTPUT_SHEET_ID)

    print(f"\n☁️  Uploading {STUDENT_LEVEL_WORKSHEET}...")
    try:
        worksheet = sheet.worksheet(STUDENT_LEVEL_WORKSHEET)
        worksheet.clear()
        set_with_dataframe(worksheet, df_streaks, include_index=False, include_column_header=True)
        print(f"  ✓ {STUDENT_LEVEL_WORKSHEET}")
    except Exception:
        worksheet = sheet.add_worksheet(STUDENT_LEVEL_WORKSHEET, rows=5000, cols=150)
        set_with_dataframe(worksheet, df_streaks, include_index=False, include_column_header=True)
        print(f"  ✓ Created {STUDENT_LEVEL_WORKSHEET}")

    # ──────────────────────────────────────────────────────────────────────
    # Cell 54
    # ──────────────────────────────────────────────────────────────────────
    import re
    import pandas as pd
    import numpy as np
    import requests
    from gspread_dataframe import set_with_dataframe

    # =====================================================================
    # CONFIG
    # =====================================================================

    METABASE_HOST = "https://metabase-lierhfgoeiwhr.newtonschool.co"

    # Set once you've saved inactivity_streaks.sql as a Metabase card.
    INACTIVITY_STREAK_CARD_ID = 11690  # e.g. 11632  "Consecutive Inactivity 7 15 30"

    OUTPUT_SHEET_ID = "1OVxh7NkJ5hvbL2lhFH_YTRvt-Yxxqn3pLkJNSUz1lrI"
    STUDENT_LEVEL_WORKSHEET = "Inactivity-7-15-30-StudentLevel"

    # Period length in days for each granularity prefix, matching the SQL's own
    # definition EXACTLY:
    #   w -> 7-day blocks   (12 periods, w0..w11)
    #   p -> 15-day blocks  (16 periods, p0..p15)
    #   m -> 30-day blocks  (8 periods,  m0..m7) -- a FIXED day-count block here,
    #        NOT a calendar-month difference like the "MOM" period type used in the
    #        separate WOW/15D/MOM activity retention scripts. Those are two
    #        different definitions of "month" across different cards -- mixing them
    #        up would silently miscalculate elapsed periods.
    GRANULARITY_DAYS = {"w": 7, "p": 15, "m": 30}
    GRANULARITY_MAX_INDEX = {"w": 11, "p": 15, "m": 7}

    FLAG_RE = re.compile(r"^([wpm])(\d+)_inactive_streak$")


    def _parse_datetime_flexible(series: pd.Series) -> pd.Series:
        parsed = pd.to_datetime(series, format="ISO8601", errors="coerce")
        still_missing = parsed.isna() & series.notna()
        if still_missing.any():
            parsed.loc[still_missing] = pd.to_datetime(
                series[still_missing], format="%B %d, %Y, %I:%M %p", errors="coerce"
            )
        return parsed


    def _to_bool(s: pd.Series) -> pd.Series:
        """Metabase JSON gives real bools for `_available`, but CSV/gspread
        round-trips can turn them into 'true'/'false' strings or 0/1."""
        if s.dtype == bool:
            return s
        if pd.api.types.is_numeric_dtype(s):
            return s.fillna(0).astype(float).gt(0)
        return s.astype(str).str.strip().str.lower().isin({"true", "1", "t", "yes"})


    def normalise_inactivity_flags(df: pd.DataFrame) -> pd.DataFrame:
        """Gate every {prefix}{i}_inactive_streak on its {prefix}{i}_available flag.

        Unlike the streak-ACTIVE card, this SQL already emits an explicit
        `_available` column per period and already returns NULL for not-yet-due
        periods -- so this function trusts the SQL rather than recomputing
        availability from batch_month_start.

        That difference is deliberate. The old streak-active script derived
        availability as `days_since_start // period_len >= idx`, which marks a
        period available as soon as it has STARTED. For an inactivity metric that
        is too loose: a 7-day silence cannot be observed in a week that still has
        6 days left to run, so the period would read 0 ("not inactive") purely
        because the days haven't happened -- the exact false-negative the
        _available flag exists to prevent. The SQL requires the period to be fully
        ELAPSED (last_day = L*(k+1)-1). If `_available` is missing we fall back to
        that same fully-elapsed rule, NOT the has-started one.

        0 vs NaN after this function:
            1   -> period elapsed, a full-length silence was found
            0   -> period elapsed, no qualifying silence
            NaN -> period has not fully elapsed; excluded from any denominator
        """
        df = df.copy()

        flag_cols = [c for c in df.columns if FLAG_RE.match(c)]
        if not flag_cols:
            raise ValueError(
                "No *_inactive_streak columns found. Is INACTIVITY_STREAK_CARD_ID "
                "pointing at the inactivity card rather than the streak-active one?"
            )

        have_available = all(f"{FLAG_RE.match(c).group(1)}{FLAG_RE.match(c).group(2)}_available"
                             in df.columns for c in flag_cols)

        if not have_available:
            print("  ⚠️  Card has no *_available columns -- falling back to computing "
                  "fully-elapsed periods from batch_month_start")
            today = pd.Timestamp.now().normalize()
            days_since_start = (today - df["batch_month_start"]).dt.days

        for col in flag_cols:
            prefix, idx = FLAG_RE.match(col).groups()
            idx = int(idx)
            period_len = GRANULARITY_DAYS[prefix]

            if have_available:
                available = _to_bool(df[f"{prefix}{idx}_available"])
            else:
                # Fully elapsed, matching the SQL: last day of period idx is
                # L*(idx+1)-1 days after batch start.
                available = days_since_start >= (period_len * (idx + 1) - 1)

            flag = pd.to_numeric(df[col], errors="coerce")
            df[col] = np.where(available, flag.fillna(0).astype(int), np.nan)
            df[f"{prefix}{idx}_available"] = available.astype(int)

        print(f"  ✓ Gated {len(flag_cols)} inactivity flags on their _available columns "
              f"(7-day, 15-day, 30-day-block)")
        return df


    def load_and_merge_inactivity_data(metabase_card_id, data_type_name):
        """Load 7/15/30-day inactivity-streak data + Groomers + Master Data."""

        print(f"📥 Loading {data_type_name} Data")

        res = requests.post(
            f"{METABASE_HOST}/api/card/{metabase_card_id}/query/json",
            headers={"Content-Type": "application/json", "X-Metabase-Session": token},
            timeout=3600,
        )
        res.raise_for_status()

        df_raw = pd.DataFrame(res.json())
        print(f"  ✓ Loaded {len(df_raw)} rows")

        df_raw["user_id"] = df_raw["user_id"].astype(str).str.strip()
        if "batch_month_start" in df_raw.columns:
            df_raw["batch_month_start"] = _parse_datetime_flexible(df_raw["batch_month_start"])

        df_raw = normalise_inactivity_flags(df_raw)

        # The SQL returns one row per (user_id, au_batch_name) -- a student in two
        # batches legitimately has two rows, so dedupe on the PAIR, not user_id.
        n_before = len(df_raw)
        df_raw = df_raw.drop_duplicates(subset=["user_id", "au_batch_name"])
        if n_before - len(df_raw) > 0:
            print(f"  ⚠️  Dropped {n_before - len(df_raw)} duplicate (user_id, au_batch_name) rows")

        df_filtered = df_raw[df_raw["user_id"].isin(approved_ids)].copy()

        # Merge with Groomers (deduplicated on user_id to prevent row fan-out)
        df_merged = df_filtered.merge(
            df_groomers_clean[["user_id", "Enrolled Status", "Phase"]].drop_duplicates(subset="user_id"),
            on="user_id",
            how="left",
        )

        if master_data_available:
            available_master_cols = ["user_id"]
            desired_cols = [
               'Persona', 'Age Bracket', 'Apti Bucket', 'CTC Bracket', "Learner's Brackets",
                       '12th Bucket', 'Placeability Bucket', 'Background', 'Financial Status Cleaned','Placeability Buckets',
                       'Employment Status', 'Batch', 'Batch Name','Grad CGPA',' Grad bin','Working ','Work ex bracket',
                'Age bracket','CTC bracket','Fin Bucket'
            ]
            for col in desired_cols:
                if col in df_master.columns:
                    available_master_cols.append(col)

            df_merged = df_merged.merge(
                df_master[available_master_cols].drop_duplicates(subset="user_id"),
                on="user_id",
                how="left",
            )

        return df_merged


    def summarize_inactivity(student_level: pd.DataFrame, prefix: str) -> pd.DataFrame:
        """Batch x period table: share of students with a full-length silence.

        Denominator is SUM(_available), never COUNT(*) -- periods that haven't
        elapsed are NaN and must not dilute the rate toward zero.
        """
        sl = student_level.copy()
        sl["cohort"] = sl["batch_month_start"].dt.strftime("%b %Y").fillna("Unknown")
        sl["_sort"] = sl["batch_month_start"].dt.to_period("M")

        rows = []
        for (cohort, sort_key), grp in sl.groupby(["cohort", "_sort"]):
            row = {"Batch": cohort, "Batch count": len(grp), "_sort": sort_key}
            for i in range(0, GRANULARITY_MAX_INDEX[prefix] + 1):
                avail = grp[f"{prefix}{i}_available"].astype(bool)
                flag = grp[f"{prefix}{i}_inactive_streak"]
                row[f"{prefix}{i}"] = (
                    round(flag[avail].mean() * 100, 1) if avail.sum() > 0 else None
                )
            rows.append(row)

        return pd.DataFrame(rows).sort_values("_sort").drop(columns="_sort").reset_index(drop=True)


    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 1: Load Groomers Data (Once)
    # ═══════════════════════════════════════════════════════════════════════════
    print("📥 STEP 1: Load Groomers Data")

    workbook_groomers = gc.open("Groomers")
    worksheet_groomers = workbook_groomers.worksheet("Groomers")
    data_groomers = worksheet_groomers.get_all_values()

    df_groomers = pd.DataFrame(data_groomers[1:], columns=data_groomers[0])
    df_groomers = df_groomers.rename(columns={"UserID": "user_id"})
    df_groomers["user_id"] = df_groomers["user_id"].astype(str).str.strip()

    df_groomers_clean = df_groomers[
        (df_groomers["Enrolled Status"] != "Refund Requested")
        & (df_groomers["Phase"] != "Unavailable")
        & (df_groomers["Enrolled Status"] != "DPD/Foreclosed")
    ].copy()

    approved_ids = df_groomers_clean["user_id"].unique().tolist()
    print(f"✓ Approved Students: {len(approved_ids)}")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 2: Load Master Data (Once)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n📥 STEP 2: Load Master Data")

    try:
        workbook_master = gc.open("DS Full program - All Intake 2026")
        worksheet_master = workbook_master.worksheet("Master Data 2023-2026")
        data_master = worksheet_master.get_all_values()

        df_master = pd.DataFrame(data_master[1:], columns=data_master[0])
        df_master = df_master.rename(columns={"User ID ": "user_id"})
        df_master["user_id"] = df_master["user_id"].astype(str).str.strip()
        df_master = df_master[~df_master["Persona"].isin(["NF", "#N/A"]) & df_master["Persona"].notna()].copy()

        print(f"✓ Loaded {len(df_master)} rows from Master Data")
        master_data_available = True
    except Exception as e:
        print(f"⚠️  Could not load Master Data: {e}")
        master_data_available = False

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 3: Rolling Consecutive-Day INACTIVITY (7/15/30-day)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "=" * 80)
    print("PROCESSING: ROLLING CONSECUTIVE-DAY INACTIVITY (7 / 15 / 30)")
    print("=" * 80)

    if INACTIVITY_STREAK_CARD_ID is None:
        raise SystemExit(
            "Set INACTIVITY_STREAK_CARD_ID once you've saved inactivity_streaks.sql "
            "as a Metabase card."
        )

    df_inactive = load_and_merge_inactivity_data(INACTIVITY_STREAK_CARD_ID, "Consecutive-Day Inactivity")
    print(f"✓ Merged inactivity flags for {len(df_inactive)} approved students")

    # Sanity read: rate must be over available students only.
    for prefix, label in [("w", "7-day"), ("p", "15-day"), ("m", "30-day")]:
        avail = df_inactive[f"{prefix}0_available"].sum()
        flagged = df_inactive[f"{prefix}0_inactive_streak"].sum()
        rate = f"{flagged / avail:.1%}" if avail else "n/a"
        print(f"  {label} period 0: available={avail:.0f}  silent={flagged:.0f}  ({rate})")

    # ═══════════════════════════════════════════════════════════════════════════
    # STEP 4: Upload to Google Sheets (Student Level + one summary per granularity)
    # ═══════════════════════════════════════════════════════════════════════════
    print("\n" + "=" * 80)
    print("UPLOADING TO GOOGLE SHEETS")
    print("=" * 80)

    sheet = gc.open_by_key(OUTPUT_SHEET_ID)


    def _upload(worksheet_name, frame, rows=5000, cols=250):
        print(f"\n☁️  Uploading {worksheet_name}...")
        try:
            ws = sheet.worksheet(worksheet_name)
            ws.clear()
            set_with_dataframe(ws, frame, include_index=False, include_column_header=True)
            print(f"  ✓ {worksheet_name}")
        except Exception:
            ws = sheet.add_worksheet(worksheet_name, rows=rows, cols=cols)
            set_with_dataframe(ws, frame, include_index=False, include_column_header=True)
            print(f"  ✓ Created {worksheet_name}")


    _upload(STUDENT_LEVEL_WORKSHEET, df_inactive)

    for prefix, label in [("w", "7D"), ("p", "15D"), ("m", "30D")]:
        _upload(f"BatchSummary-inactivity-{label}",
                summarize_inactivity(df_inactive, prefix),
                rows=200, cols=25)

except Exception as e:
    print(f"❌ Pipeline failed: {e}")
    traceback.print_exc()
    sys.exit(1)

mins, secs = divmod(time.time() - start_time, 60)
print(f"\n🎯 Activity Dashboards Pipeline completed successfully in {int(mins)}m {int(secs)}s")
sys.exit(0)
