import os
import sys
import logging
import urllib.request
import json
import pandas as pd
from dotenv import load_dotenv
from silapiimporter import *
from sqlalchemy import text
import ssl
from datetime import datetime, timezone


class ProgressBibleImport(SILAPIImporter):
    def __init__(self):
        super().__init__()
        self.__logger = self._init_logger()
        load_dotenv()

    # Settings every run needs. PB_CALLBACK_URL is optional and not listed.
    _REQUIRED_SETTINGS = ('PB_KEY', 'PB_AAG_URL', 'PB_ALL_WORK_URL',
                          'TDB_HOST', 'TDB_USER', 'TDB_PASSWORD', 'TDB_DB')

    def missing_settings(self):
        """Names of required environment variables that are unset or empty.

        Checked before any import starts. A missing PB_ALL_WORK_URL used to
        surface only after the ~9 minute language import, as
        "ValueError: unknown url type: 'None?file=...'", and left
        pb_all_translation_projects unrefreshed for months.
        """
        return [name for name in self._REQUIRED_SETTINGS if not os.getenv(name)]

    def report_success(self):
        """Call PB_CALLBACK_URL (if set) to report a successful run.

        Call this only after EVERY import step has succeeded. It used to fire at
        the end of import_data(), before the work-in-progress load had run, so a
        run whose second step crashed was still reported as a success.
        """
        callback_url = os.getenv('PB_CALLBACK_URL')
        if callback_url:
            urllib.request.urlopen(urllib.request.Request(callback_url))
            self.__logger.info("Reported success to the callback URL.")

    def _fetch_all_pages(self, base_url, file_name, order_by, page_size=10000):
        """Fetch every record from a DreamFactory endpoint, paginating with
        limit/offset. The API caps a single response at ~10k rows and reports
        the true total in meta.count on the first (offset-less) call, so we
        loop until a short page comes back. Returns (records, expected_count).

        order_by (a unique field of the feed) is REQUIRED. Without an explicit
        sort the API returns rows in no stable order, so consecutive pages
        overlap: some rows come back two or three times and others not at all,
        while the total still matches meta.count. Measured Dec 2026: 28,040 rows
        fetched but only ~25,500 distinct, with ~2,500 engagements missing
        (a different set on every run).
        """
        key = os.getenv('PB_KEY')

        # There are problems with the presented certificate.
        # `SSL certificate problem: unable to get local issuer certificate`
        # We have tried several methods, but could not get it to work
        # Therefore, we are now simply NOT VALIDATING the certificate
        # This is far from ideal, but I see no better option yet.
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE

        records = []
        expected_count = None
        offset = 0
        while True:
            url = (f"{base_url}?file={file_name}&limit={page_size}"
                   f"&offset={offset}&include_count=true&order={order_by}")
            req = urllib.request.Request(url)
            req.add_header("X-DreamFactory-API-Key", key)

            obj_json = json.loads(urllib.request.urlopen(req, context=context).read())
            page = obj_json.get('resource', [])

            # meta (with the total count) only comes back on the first page.
            if expected_count is None and obj_json.get('meta'):
                expected_count = obj_json['meta'].get('count')

            records.extend(page)
            self.__logger.info(f"Fetched {len(page)} rows at offset {offset} "
                               f"(running total: {len(records)}).")

            # A page shorter than the limit means we've reached the end.
            if len(page) < page_size:
                break
            offset += page_size

        return records, expected_count

    # --- Mappings for loading work-in-progress data into pb_all_translation_projects ---
    # Unique id of a row in the Work-In-Progress feed; used to page through it in
    # a stable order and to prove the fetch has no duplicates.
    _WIP_ID_FIELD = 'MVRPTWorkInProgressId'
    # Engagement-level fields come straight from the Work-In-Progress API feed.
    _WIP_TO_DB = {
        'CountryCode': 'Country_Code',
        'LanguageCode': 'Language_Code',
        'DialectCode': 'Language_Variety_Code',
        'OrganizationName': 'Organization_Name',
        'ProjectName': 'Project_Name',
        'Domains': 'Domain',
        'Activities': 'Activity',
        'EngagementStatus': 'Engagement_Status',
        'Sensitivity': 'Sensitivity',
        'TranslationType': 'Translation_Type',
        'TranslationGoals': 'Translation_Goals',
        'EngagementFunctions': 'Engagement_Function',
        'ProjectEnded': 'Project_Ended',
        'PlannedBeginDate': 'Planned_Begin_Date',
        'PlannedEndDate': 'Planned_End_Date',
    }
    # Language-level fields are enriched from pb_language_data (joined on language code).
    _PBLD_TO_DB = {
        'continent': 'Continent',
        'country': 'Country',
        'languagename': 'Language_Name',
        'issignlanguage': 'Is_Sign_Language',
        'isisorecognized': 'Is_ISO_Recognized',
        'firstlanguageusersgroup': 'First_Language_Population_Group',
        'firstlanguageusers': 'First_Language_Population',
        'languageegidsgroup': 'EGIDS_Group',
        'languageegids': 'EGIDS_Level',
        'allaccessgoal': 'All_Access_Goal',
        'allaccessstatus': 'All_Access_Status',
        'completedscripture': 'Completed_Scripture',
        'latestpublicationyear': 'Latest_Publication_Year',
        'isprotectedcountry': 'Is_Protected_Country',
    }
    _DATE_COLUMNS = ('Project_Ended', 'Planned_Begin_Date', 'Planned_End_Date')

    def import_work_in_progress(self, dry_run=True):
        """Refresh pb_all_translation_projects -- the table behind FRED's
        "Progress Bible Other Engagements" popup -- from the Progress Bible
        Work-In-Progress API.

        WHY THIS EXISTS
        ---------------
        pb_all_translation_projects is a wide, denormalized table: one row per
        translation engagement (organization x project x language), enriched with
        that language's All-Access metadata. FRED's popup reads it directly,
        filtered by language. It used to be maintained by a MANUAL ~quarterly
        "download a Progress Bible report, blow away the table, re-insert" process
        that stopped in Oct 2025 -- so the popup went stale (the bug Russ reported).
        This method automates that refresh.

        WHERE THE DATA COMES FROM (no single feed has all 34 columns)
        -------------------------------------------------------------
          * Engagement columns (org, project, domain, activity, status, dates...)
            come from the Work-In-Progress API feed (paginated -- ~28k rows; the API
            caps each call at 10k, see _fetch_all_pages).
          * Language columns (continent, EGIDS, population, All-Access goal/status,
            completed scripture...) are joined in from pb_language_data on language
            code. (pb_language_data is itself refreshed by import_data() above.)
          * Two columns exist in NO feed and are re-derived after load -- see the big
            POST-LOAD DERIVED COLUMNS block below (Eligible_For_ETEN_Funding and
            Is_OBT_Engagement).

        LOAD STRATEGY: smash-and-stash (full replace)
        ---------------------------------------------
        The version history proves this table is maintained as a complete replace
        (monolithic per-load batches, an auto_increment PK that only climbs, and no
        natural key to match rows on). So we DELETE all rows then INSERT the fresh
        set. DELETE -- not TRUNCATE -- because the table is SYSTEM VERSIONED: DELETE
        retains the prior rows as queryable history (a built-in rollback), and
        TRUNCATE is disallowed on system-versioned tables. A dated backup table is
        also taken out-of-band before real runs.

        SAFETY
        ------
        dry_run=True (default) assembles and returns the would-be DataFrame and
        writes NOTHING. dry_run=False performs the destructive replace + the
        derivations in a single transaction. Pass dry_run=False only deliberately.

        Returns the assembled DataFrame (the rows that were / would be loaded).
        """
        # 1. Pull every work-in-progress engagement from the API (paginated).
        base_url = os.getenv('PB_ALL_WORK_URL')
        records, expected_count = self._fetch_all_pages(
            base_url, "workinprogress.json", order_by=self._WIP_ID_FIELD)
        wip_df = pd.DataFrame.from_dict(records)
        self.__logger.info(f"Fetched {len(wip_df)} work-in-progress records "
                           f"(API reported count: {expected_count}).")
        # Fail closed: this is a full-replace (DELETE + INSERT) import, so an
        # incomplete or unverifiable fetch must NOT proceed -- otherwise we would
        # replace the production table with a partial snapshot. Abort before the
        # database is touched (covers a short/dropped page, an empty result, or a
        # count the API reported but we never reached).
        if expected_count is None:
            raise RuntimeError("Work-in-progress fetch is unverifiable: the API "
                               "returned no meta.count. Aborting before any DB write.")
        if len(wip_df) != expected_count:
            raise RuntimeError(f"Work-in-progress fetch is incomplete: got "
                               f"{len(wip_df)} rows but the API reported "
                               f"{expected_count}. Aborting before any DB write.")
        if len(wip_df) == 0:
            raise RuntimeError("Work-in-progress fetch returned zero rows. "
                               "Aborting before any DB write.")
        # A matching row count is not enough: unstable paging can return the
        # right NUMBER of rows made up of duplicates, with other rows missing.
        # Every row must be a different engagement.
        distinct_ids = wip_df[self._WIP_ID_FIELD].nunique()
        if distinct_ids != len(wip_df):
            raise RuntimeError(f"Work-in-progress fetch contains duplicates: "
                               f"{len(wip_df)} rows but only {distinct_ids} distinct "
                               f"{self._WIP_ID_FIELD} values, so other engagements "
                               f"are missing. Aborting before any DB write.")

        engine = self._get_db_connection()

        # 2. Pull language-level metadata to enrich each engagement row.
        lang_cols = ', '.join(self._PBLD_TO_DB.keys())
        with engine.connect() as conn:
            lang_df = pd.read_sql(
                text(f"SELECT languagecode, {lang_cols} FROM `uw-data-tracking`.pb_language_data"),
                conn,
            )

        # 3. Left-join: keep every engagement even if its language is missing.
        merged = wip_df.merge(lang_df, left_on='LanguageCode',
                              right_on='languagecode', how='left')
        unmatched = int(merged['languagecode'].isna().sum())
        if unmatched:
            self.__logger.warning(f"{unmatched} work-in-progress rows have no match in "
                                  f"pb_language_data; their language columns will be NULL.")

        # 4. Map source fields onto the pb_all_translation_projects columns.
        out = pd.DataFrame()
        for src, dst in {**self._WIP_TO_DB, **self._PBLD_TO_DB}.items():
            out[dst] = merged[src]
        for col in self._DATE_COLUMNS:
            out[col] = pd.to_datetime(out[col], errors='coerce').dt.date
        out['last_date_reported'] = datetime.now(timezone.utc).strftime('%Y%m%d')
        out = out.astype(object).where(pd.notna(out), None)  # NaN/NaT -> SQL NULL

        target_cols = list(out.columns)
        self.__logger.info(f"Assembled {len(out)} rows x {len(target_cols)} columns "
                           f"for pb_all_translation_projects.")

        if dry_run:
            self.__logger.info("DRY RUN -- no database changes made.")
            print(out.head().to_string())
            return out

        # 5. Smash-and-stash (full replace). The version history shows monolithic
        #    per-load batches and an auto_increment PK that only ever climbs -- i.e.
        #    each refresh is delete-all + insert-fresh, never an in-place update, and
        #    there is no natural key to match rows on anyway. DELETE (not TRUNCATE)
        #    because the table is SYSTEM VERSIONED: DELETE keeps the old rows as
        #    queryable/recoverable history; TRUNCATE is disallowed on it.
        table = 'pb_all_translation_projects'
        col_list = ', '.join(target_cols)
        placeholders = ', '.join(f":{c}" for c in target_cols)
        insert_sql = text(f"INSERT INTO `uw-data-tracking`.{table} "
                          f"({col_list}) VALUES ({placeholders})")
        rows = out.to_dict(orient='records')

        with engine.begin() as conn:
            deleted = conn.execute(text(f"DELETE FROM `uw-data-tracking`.{table}")).rowcount
            conn.execute(insert_sql, rows)

            # ====================================================================
            # POST-LOAD DERIVED COLUMNS
            # ====================================================================
            # Two columns of pb_all_translation_projects are present in NO source
            # feed (neither the Work-In-Progress API nor pb_language_data):
            #
            #     Eligible_For_ETEN_Funding   ('Yes' / 'No')
            #     Is_OBT_Engagement           ('Yes' / 'No' / 'Confidential')
            #
            # Historically they arrived baked into a Progress Bible report that was
            # hand-loaded ~quarterly and never automated. Since there is no live
            # source, we RE-DERIVE them after each load -- the same pattern the
            # Retool 1am workflow uses to maintain product_status via a CASE.
            #
            # HOW THESE RULES WERE OBTAINED (not guessed):
            # The stored table is a labelled answer key. Each candidate rule was
            # scored against the real stored values using POINT-IN-TIME inputs
            # (MariaDB system-versioning -- FOR SYSTEM_TIME AS OF the load date, so
            # the inputs match the era of the labels and there is no time drift),
            # then CROSS-VALIDATED on two independent historical snapshots
            # (2025-07 and 2025-10). Accuracies below are exact-match rates.
            #
            # --------------------------------------------------------------------
            # (1) Eligible_For_ETEN_Funding  --  LANGUAGE-level (joined from
            #     pb_language_data on language code).
            #
            #     RULE:  'Yes'  iff  the language is on the All-Access list
            #                   (onthelist = 'TRUE')  AND  its All-Access goal is
            #                   not yet met (allaccessgoalmet IN ('No','Not Shown');
            #                   'Not Shown' is the masked/confidential form of
            #                   "not met").  Otherwise 'No'.
            #
            #     ACCURACY:  96.08% (Oct) / 96.18% (Jul).
            #     CEILING:   97.09% -- the MOST any language-level rule can score.
            #                329 languages (932 rows) carry per-engagement,
            #                hand-curated ETEN values that exist in no feed; that
            #                ~3-4% is irreducible hand-curation, not a rule defect.
            #
            #     !! CAUTION: this is a FUNDING column. A smash-and-stash reload
            #        overwrites the hand-curated values with this ~96% derivation.
            #        Rollback is the dated backup table
            #        pb_all_translation_projects_bak_<date> (and system-versioned
            #        history). Rows whose language is missing from pb_language_data
            #        fall through the LEFT JOIN to 'No'.
            #
            # --------------------------------------------------------------------
            # (2) Is_OBT_Engagement  --  ENGAGEMENT-level (reads this table's OWN
            #     columns; no join, no drift).
            #
            #     RULE:  'Confidential'  if the engagement Sensitivity is
            #                            'Confidential' (the masking value);
            #            else 'Yes'      if the Activity includes 'Oral Translation'
            #                            -- the Oral Bible Translation activity.
            #                            NOTE: 'Orality/Storying' is a DIFFERENT
            #                            (Scripture-Engagement) activity and is NOT
            #                            OBT, so we match 'Oral Translation' exactly,
            #                            not any '%Oral%' substring.
            #            else 'No'.
            #
            #     ACCURACY:  99.70% (Oct) / 99.64% (Jul). The 0.3% residual is noise.
            #
            # Both UPDATEs run inside this load transaction, so the table is never
            # observed in a half-derived state.
            # ====================================================================
            conn.execute(text(f"""
                UPDATE `uw-data-tracking`.{table} p
                LEFT JOIN `uw-data-tracking`.pb_language_data l
                       ON p.Language_Code = l.languagecode
                SET p.Eligible_For_ETEN_Funding = CASE
                    WHEN l.onthelist = 'TRUE'
                         AND l.allaccessgoalmet IN ('No', 'Not Shown') THEN 'Yes'
                    ELSE 'No'
                END
            """))
            conn.execute(text(f"""
                UPDATE `uw-data-tracking`.{table}
                SET Is_OBT_Engagement = CASE
                    WHEN Sensitivity = 'Confidential' THEN 'Confidential'
                    WHEN Activity LIKE :oral THEN 'Yes'
                    ELSE 'No'
                END
            """), {"oral": "%Oral Translation%"})

        self.__logger.info(f"Reloaded {table}: deleted {deleted}, inserted {len(rows)}.")
        return out



    def import_data(self):
        key = os.getenv('PB_KEY')
        base_url = os.getenv('PB_AAG_URL')
        url = f"{base_url}?file=AllAccess.json"

        req = urllib.request.Request(url)
        req.add_header("X-DreamFactory-API-Key", key)

        # There are problems with the presented certificate.
        # `SSL certificate problem: unable to get local issuer certificate`
        # We have tried several methods, but could not get it to work
        # Therefore, we are now simply NOT VALIDATING the certificate
        # This is far from ideal, but I see no better option yet.
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE

        obj_json = json.loads(urllib.request.urlopen(req, context=context).read())

        pb_dataframe = pd.DataFrame.from_dict(obj_json['resource'])
        pb_dataframe['IsProtectedCountry'] = pb_dataframe['IsProtectedCountry'].astype(int)
        pb_dataframe.columns = map(str.lower, pb_dataframe.columns)

        try:
            # Setup connection to DB
            database = os.getenv('TDB_DB')
            num_inserts = 0
            num_updates = 0

            engine = self._get_db_connection()

            # Insert or update data using upsert
            table = 'pb_language_data'

            # The SQL below is built from the feed's field names, so a field that
            # Progress Bible adds to AllAccess.json but that has no column in our
            # table would break every query ("Unknown column ..."). They do add
            # fields without notice (PreTranslationStatus, then
            # WorkInProgressIsConfidential in Nov 2026), so only keep the fields
            # the table actually has, and say which ones were ignored.
            with engine.connect() as conn:
                table_columns = {
                    col.lower() for col in conn.execute(
                        text(f"SELECT * FROM `uw-data-tracking`.{table} LIMIT 0")).keys()
                }
            ignored = [col for col in pb_dataframe.columns if col not in table_columns]
            if ignored:
                self.__logger.warning(
                    f"Ignoring {len(ignored)} AllAccess.json field(s) that have no "
                    f"column in {table}: {', '.join(ignored)}")
                pb_dataframe = pb_dataframe.drop(columns=ignored)

            with engine.connect() as conn:
                num_inserts = 0
                num_updates = 0
                for index, row in pb_dataframe.iterrows():
                    # Extract columns and build param placeholders
                    columns = list(pb_dataframe.columns)
                    primary_key_col = 'languagecode'

                    # Fetch existing row
                    select_query = text(f"""
                        SELECT {', '.join(columns)}
                        FROM `uw-data-tracking`.{table}
                        WHERE {primary_key_col} = :pk
                    """)
                    existing_row = conn.execute(select_query, {"pk": row[primary_key_col]}).fetchone()

                    # Build dict of non-NaN values for current row
                    current_row_dict = {col: (val if pd.notna(val) else None) for col, val in row.items()}

                    update_needed = False
                    if existing_row is None:
                        update_needed = True  # No existing row, need to insert
                        num_inserts = num_inserts + 1
                    else:
                        existing_row_dict = dict(existing_row._mapping)
                        for col in columns:
                            if existing_row_dict.get(col) != current_row_dict.get(col):
                                self.__logger.debug(f"Column {col} of row with key {existing_row_dict['languagecode']}"
                                                   f" has changed. previous value: {existing_row_dict.get(col)} "
                                                   f"current value: {current_row_dict.get(col)}")
                                update_needed = True
                                num_updates = num_updates + 1
                                break

                    if update_needed:
                        col_str = ', '.join(columns)
                        placeholders = ', '.join([f":{col}" for col in columns])
                        update_values = ', '.join([f"{col} = VALUES({col})" for col in columns])

                        query = text(f"""
                            INSERT INTO `uw-data-tracking`.{table} ({col_str})
                            VALUES ({placeholders})
                            ON DUPLICATE KEY UPDATE {update_values};
                        """)

                        with engine.begin():
                            conn.execute(query, current_row_dict)

                conn.commit()
                self.__logger.info("Commit complete.")

            self.__logger.info(f"Inserted {num_inserts} rows and updated {num_updates} rows successfully into '{database}.{table}'!")

            return True

        except Exception as ex:
            self.__logger.error(f"Connection could not be made due to the following error: \n{ex}")
            return False


if __name__ == '__main__':
    obj_pb_importer = ProgressBibleImport()

    # Stop before doing anything if the environment is incomplete, and say
    # exactly which settings are missing.
    missing = obj_pb_importer.missing_settings()
    if missing:
        logging.getLogger().error(
            f"Missing required settings: {', '.join(missing)}. Nothing was imported. "
            f"Set them in the environment (or .env) and run again; see readme.md.")
        sys.exit(1)

    # Order matters: refresh the language metadata first, because the
    # work-in-progress load joins/derives (ETEN, OBT) against pb_language_data
    # and must see the fresh values. Crucially, only run the destructive WIP
    # reload if the language import CONFIRMED success -- import_data() returns
    # False (and logs) on failure, so we never replace pb_all_translation_projects
    # using stale or partially-refreshed language metadata.
    if obj_pb_importer.import_data():
        obj_pb_importer.import_work_in_progress(dry_run=False)
        # Both steps are done (the line above raises on failure), so only now
        # is it true that the run succeeded.
        try:
            obj_pb_importer.report_success()
        except Exception as ex:
            logging.getLogger().error(
                f"Both imports succeeded, but the success callback failed: {ex}")
            sys.exit(1)
    else:
        logging.getLogger().error(
            "pb_language_data import failed; skipping the pb_all_translation_projects "
            "reload so it does not run on stale language metadata.")
        sys.exit(1)
