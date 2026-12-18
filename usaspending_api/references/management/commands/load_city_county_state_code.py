import argparse
import logging
import zipfile
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Generator

from django.core.management.base import BaseCommand
from django.db import connection, transaction

from usaspending_api.common.etl.postgres import ETLTable, ETLTemporaryTable, operations
from usaspending_api.common.helpers.sql_helpers import execute_dml_sql
from usaspending_api.common.helpers.timing_helpers import ScriptTimer as Timer
from usaspending_api.common.retrieve_file_from_uri import RetrieveFileFromUri
from usaspending_api.common.zip import extract_single_file_zip
from usaspending_api.etl.operations.subaward.update_city_county import (
    update_subaward_city_county,
)
from usaspending_api.references.models import CityCountyStateCode

logger = logging.getLogger("script")


MAX_CHANGE_PERCENT = 20

STATE_NAME_TO_ALPHA = {
    "ALABAMA": "AL",
    "ALASKA": "AK",
    "AMERICAN SAMOA": "AS",
    "ARIZONA": "AZ",
    "ARKANSAS": "AR",
    "BAJA CALIFORNIA NORTE": "BCN",
    "CALIFORNIA": "CA",
    "COLORADO": "CO",
    "COMMONWEALTH OF THE NORTHERN MARIANA ISLANDS": "MP",
    "CONNECTICUT": "CT",
    "DELAWARE": "DE",
    "DISTRICT OF COLUMBIA": "DC",
    "FLORIDA": "FL",
    "GEORGIA": "GA",
    "GUAM": "GU",
    "HAWAII": "HI",
    "IDAHO": "ID",
    "ILLINOIS": "IL",
    "INDIANA": "IN",
    "IOWA": "IA",
    "KANSAS": "KS",
    "KENTUCKY": "KY",
    "LOUISIANA": "LA",
    "MAINE": "ME",
    "MANITOBA": "MB",
    "MARYLAND": "MD",
    "MASSACHUSETTS": "MA",
    "MICHIGAN": "MI",
    "MINNESOTA": "MN",
    "MISSISSIPPI": "MS",
    "MISSOURI": "MO",
    "MONTANA": "MT",
    "NEBRASKA": "NE",
    "NEVADA": "NV",
    "NEW HAMPSHIRE": "NH",
    "NEW JERSEY": "NJ",
    "NEW MEXICO": "NM",
    "NEW YORK": "NY",
    "NORTH CAROLINA": "NC",
    "NORTH DAKOTA": "ND",
    "OHIO": "OH",
    "OKLAHOMA": "OK",
    "OREGON": "OR",
    "PENNSYLVANIA": "PA",
    "PUERTO RICO": "PR",
    "RHODE ISLAND": "RI",
    "SASKATCHEWAN": "SK",
    "SOUTH CAROLINA": "SC",
    "SOUTH DAKOTA": "SD",
    "TENNESSEE": "TN",
    "TEXAS": "TX",
    "UNITED STATES VIRGIN ISLANDS": "VI",
    "UTAH": "UT",
    "VERMONT": "VT",
    "VIRGINIA": "VA",
    "WASHINGTON": "WA",
    "WEST VIRGINIA": "WV",
    "WISCONSIN": "WI",
    "WYOMING": "WY",
    "FEDERATED STATES OF MICRONESIA": "FM",
    "PALAU": "PW",
}


class Command(BaseCommand):

    destination_table_name = CityCountyStateCode._meta.db_table
    staging_table_name = "temp_load_city_county_state_code_source"

    help = (
        f"Loads city, county, and state data from USGS/GNIS NationalFedCode pipe delimited text file "
        f"into the USAspending {destination_table_name} table."
    )

    file = None
    force = False
    working_file = None

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:

        parser.add_argument(
            "file",
            metavar="FILE",
            help=(
                "Path or URI of NationalFedCode pipe delimited text file.  Can also be a ZIP file containing only "
                "one file that is the NationalFedCode pipe delimited text file."
            ),
        )

        parser.add_argument(
            "--force",
            action="store_true",
            help=(
                f"Reloads FILE even if the max change threshold of {MAX_CHANGE_PERCENT}% is exceeded.  This "
                f"is a safety precaution to prevent accidentally updating every subaward in the system as part "
                f"of the nightly pipeline.  Will also force foreign key table links to be examined even if it "
                f"appears there were no changes."
            ),
        )

    def handle(self, *args, **options) -> None:

        self.file = options["file"]
        self.force = options["force"]

        logger.info(f"FILE: {self.file}")
        logger.info(f"FORCE SWITCH: {self.force}")
        logger.info(f"MAX CHANGE LIMIT: {'unlimited' if self.force else f'{MAX_CHANGE_PERCENT:}%'}")

        with Timer("Overall run"):
            # Ensure we have a local, unzipped copy of the file with which to work.
            with self._retrieve_file(self.file) as local_file_path:
                with self._unzip_file(local_file_path) as unzipped_file_paths:
                    self.working_files = unzipped_file_paths
                    logger.info(f"WORKING FILES: {len(self.working_files)}")
                    for file in self.working_files:
                        self._validate_input_file_header(file)
                    self._process_file()

        # Unzipped file should be gone at this point.
        self.working_file = None

    def _process_file(self) -> None:
        try:
            with transaction.atomic():
                with Timer("Load file"):
                    change_count = self._perform_load()
                    logger.info(f"{change_count:,} rows affected overall")
                if change_count > 0 or self.force:
                    with Timer("Update subawards"):
                        subaward_count = update_subaward_city_county()
                        logger.info(f"{subaward_count:,} Subawards updated")
                t = Timer("Commit transaction")
                t.log_starting_message()
            t.log_success_message()
        except Exception:
            logger.error("ALL CHANGES ROLLED BACK DUE TO EXCEPTION")
            raise

        if change_count > 0 or self.force:
            try:
                self._vacuum_tables()
            except Exception:
                logger.error("CHANGES WERE SUCCESSFULLY COMMITTED EVEN THOUGH VACUUMS FAILED")
                raise

    @staticmethod
    @contextmanager
    def _unzip_file(file_path: Path) -> Generator[list[Path], None, None]:
        """
        ZIP file context manager.  If the file pointed to by file_path is a ZIP file,
        extracts files to a
        temporary location, yields, and cleans up afterwards.  Otherwise, effectively does nothing.
        """
        if zipfile.is_zipfile(file_path):
            with TemporaryDirectory() as temp_dir:
                with Timer("Unzip file"):
                    with zipfile.ZipFile(file_path) as zf:
                        names = [n for n in zf.namelist() if n.endswith(".txt")]
                        if not names:
                            raise RuntimeError("No files found in zip")
                        paths = [Path(zf.extract(name, path=temp_dir)) for name in
                            sorted(names)]
                yield paths
        else:
            yield [Path(file_path)]

    @staticmethod
    @contextmanager
    def _retrieve_file(file_path: Path) -> Generator[Path, None, None]:
        """
        Remote file context manager.  If file is not local, copies it to a local temporary location, yields, and
        cleans up afterwards.  Otherwise, effectively does nothing.
        """
        file = RetrieveFileFromUri(file_path)
        is_local = file.parsed_url_obj.scheme in ("file", "")  # Our best guess.

        if not is_local:
            with TemporaryDirectory() as temp_dir:
                temp_file_path = str(Path(temp_dir) / "local_file_copy")
                with Timer("Download file"):
                    file.copy(temp_file_path)
                yield temp_file_path
        else:
            yield file_path

    def _perform_load(self) -> int:
        self._create_staging_table()
        for file in self.working_files:
            self._import_file(
                file,
                (f'copy "{self.staging_table_name}" (feature_id, feature_name, feature_class, '
                f"census_code, census_class_code, gsa_code, opm_code, state_alpha, state_numeric, "
                f"county_sequence, county_name, county_numeric, date_created, date_edited, "
                f"bgn_type, bgn_authority, bgn_date, prim_lat_dms, prim_long_dms, "
                f"prim_lat_dec, prim_long_dec) from stdin with "
                f"(format csv, header, delimiter '|')")
            )
        self._map_state_names_to_alpha()
        self._deduplicate_staging_table()
        self._apply_population()


        natural_key_columns = ["feature_id", "state_alpha", "county_sequence", "county_numeric"]
        destination_table = ETLTable(self.destination_table_name, key_overrides=natural_key_columns)
        source_table = ETLTemporaryTable(self.staging_table_name)

        with Timer("Delete obsolete rows"):
            deleted_count = operations.delete_obsolete_rows(source_table, destination_table)
            logger.info(f"{deleted_count:,} rows deleted")

        with Timer("Update changed rows"):
            updated_count = operations.update_changed_rows(source_table, destination_table)
            logger.info(f"{updated_count:,} rows updated")

        with Timer("Insert missing rows"):
            inserted_count = operations.insert_missing_rows(source_table, destination_table)
            logger.info(f"{inserted_count:,} rows inserted")

        with Timer("Remove staging table"):
            execute_dml_sql(f'drop table if exists "{self.staging_table_name}"')

        change_count = deleted_count + updated_count + inserted_count
        current_record_count = CityCountyStateCode.objects.count()
        max_change_threshold = int(current_record_count * MAX_CHANGE_PERCENT / 100.0)
        if current_record_count > 0 and change_count > max_change_threshold and not self.force:
            raise RuntimeError(
                f"Exceeded maximum number of allowed changes {max_change_threshold:,} ({MAX_CHANGE_PERCENT}%).  "
                f"Use --force switch if this was intentional."
            )

        return change_count

    def _validate_input_file_header(self, file_path: Path) -> None:
        expected_header = (
            "FEATURE_ID|FEATURE_NAME|FEATURE_CLASS|CENSUS_CODE|CENSUS_CLASS_CODE|GSA_CODE|OPM_CODE|STATE_NAME|"
            "STATE_NUMERIC|COUNTY_SEQUENCE|COUNTY_NAME|COUNTY_NUMERIC|DATE_CREATED|DATE_EDITED|BGN_TYPE|"
            "BGN_AUTHORITY|BGN_DATE|PRIM_LAT_DMS|PRIM_LONG_DMS|PRIM_LAT_DEC|PRIM_LONG_DEC"
        )
        with Timer("Validating input file header"):
            with open(file_path, encoding="utf-8-sig") as csv_file:
                header = csv_file.readline().strip().upper()
            if header != expected_header:
                raise RuntimeError("Found header does not match expected header.  Invalid file format.")

    def _create_staging_table(self) -> None:
        with Timer("Create temporary staging table"):
            execute_dml_sql(f'drop table if exists "{self.staging_table_name}"')
            execute_dml_sql(
                f'create temporary table "{self.staging_table_name}"'
                f' (like "{self.destination_table_name}" including defaults)'
            )
            execute_dml_sql(f'alter table "{self.staging_table_name}" drop column "id"')

    def _import_file(self, file_path: Path, import_command: str) -> None:
        with Timer(f"Importing {file_path} to staging table"):
            psycopg_conn = connection.connection
            with psycopg_conn.cursor() as psycopg_cursor:
                with open(file_path, "r") as csv_file:
                    with psycopg_cursor.copy(import_command) as copy:
                        for row in csv_file:
                            copy.write(row)
                    logger.info(f"{psycopg_cursor.rowcount:,} rows imported")


    def _deduplicate_staging_table(self) -> None:
        deleted = execute_dml_sql(
            f"""
            delete from "{self.staging_table_name}"
            where ctid in (
                select ctid from (
                    select ctid,
                        row_number() over (
                            partition by feature_id,
                                         state_alpha,
                                         coalesce(county_sequence, -1),
                                         coalesce(county_numeric, '')
                            order by date_edited desc nulls last,
                                     date_created desc nulls last
                        ) as rn
                    from "{self.staging_table_name}"
                ) ranked
                where rn > 1
            )
            """
        )
        logger.info(f"{deleted:,} duplicated rows removed")

    def _map_state_names_to_alpha(self) -> None:
        with Timer("Map state names to state alpha codes"):
            with connection.cursor() as cursor:
                cursor.execute(
                    f"""
                    update "{self.staging_table_name}" s
                    set state_alpha = m.code
                    from unnest(%s::text[], %s::text[]) as m(name, code)
                    where upper(trim(s.state_alpha)) = m.name
                    """,
                    [list(STATE_NAME_TO_ALPHA), list(STATE_NAME_TO_ALPHA.values())]
                )
                logger.info(f"{cursor.rowcount:,} rows mapped")

    def _apply_population(self) -> None:
        with Timer("Apply census population"):
            execute_dml_sql('drop table if exists "temp_sub_est"')
            execute_dml_sql(
                'create temporary table "temp_sub_est" '
                "(state text, county text, place text, population integer)"
            )
            sub_est_path = Path(__file__).resolve().parent.parent.parent / "data" / "sub-est.csv"
            self._import_file(
                sub_est_path,
                (f"copy temp_sub_est "
                    f"(state,county,place,population) from stdin with "
                    f"(format csv, header, delimiter ',')")
            )
            with connection.cursor() as cursor:
                cursor.execute(
                    f"""
                    update "{self.staging_table_name}" s
                    set population = p.population
                    from "temp_sub_est" p
                    where s.state_numeric = p.state
                        and s.county_numeric = p.county
                        and s.census_code = p.place
                    """
                )
                logger.info(f"{cursor.rowcount:,} rows given a population")

    def _vacuum_tables(self) -> None:
        with Timer(f"Vacuum {self.destination_table_name}"):
            execute_dml_sql(f'vacuum (full, analyze) "{self.destination_table_name}"')
