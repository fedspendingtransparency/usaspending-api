from abc import abstractmethod
from functools import cached_property

from duckdb.experimental.spark.sql import SparkSession as DuckDBSparkSession
from duckdb.experimental.spark.sql.column import Column as DuckDBSparkColumn
from duckdb.experimental.spark.sql.dataframe import DataFrame as DuckDBSparkDataFrame
from pyspark.sql import Column, DataFrame

from usaspending_api.download.delta_downloads.abstract_downloads.base_download import (
    AbstractDownload,
)
from usaspending_api.download.delta_downloads.filters.monthly_download_filters import MonthlyDownloadFilters
from usaspending_api.download.delta_downloads.helpers.enums import AwardCategory, MonthlyType
from usaspending_api.download.helpers.download_annotation_functions import COVID_19_PERIOD_START


class AbstractMonthlyDownload(AbstractDownload):
    filters: MonthlyDownloadFilters

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        if isinstance(self.spark, DuckDBSparkSession):
            from duckdb.experimental.spark.sql import functions
        else:
            from pyspark.sql import functions

        self.sf = functions

        self._validate_filters_for_monthly_type()
        self._add_category_filter()

        if self.monthly_type == MonthlyType.DELTA:
            self._add_delta_filter()

    @property
    @abstractmethod
    def category(self) -> AwardCategory: ...

    @property
    @abstractmethod
    def monthly_type(self) -> MonthlyType: ...

    @cached_property
    def column_names(self) -> list[str]:
        """The names of the columns in the download file, in order"""
        return list(self.dataframes[0].columns)

    def release_dataframes(self) -> None:
        # The column names remain available after releasing the dataframes
        if "dataframes" in self.__dict__:
            _ = self.column_names
        super().release_dataframes()

    @property
    def download_table(self) -> DataFrame | DuckDBSparkDataFrame:
        return self.spark.table("rpt.transaction_download")

    @property
    def defc_for_overall_award_col(self) -> Column | DuckDBSparkColumn:
        """
        The DEFC column is only populated for transactions on or after the start of the COVID-19 period, which is the
        same logic as the Postgres monthly downloads.
        """
        covid_19_start = self.sf.to_date(self.sf.lit(COVID_19_PERIOD_START.isoformat()), "yyyy-MM-dd")
        return self.sf.when(self.sf.col("action_date") >= covid_19_start, self.sf.col("defc_for_overall_award")).alias(
            "disaster_emergency_fund_codes_for_overall_award"
        )

    def _booleans_as_text(self, df: DataFrame | DuckDBSparkDataFrame) -> DataFrame | DuckDBSparkDataFrame:
        """
        Postgres writes booleans to the CSV as "t" and "f" but Spark writes "true" and "false". Convert the boolean
        columns so the files match the Postgres monthly downloads; NULL values stay NULL.
        """
        boolean_columns = {name for name, data_type in df.dtypes if str(data_type).lower() == "boolean"}
        if not boolean_columns:
            return df

        columns = []
        for name in df.columns:
            column = self.sf.col(name)
            if name in boolean_columns:
                column = self.sf.when(column, self.sf.lit("t")).when(~column, self.sf.lit("f")).alias(name)
            columns.append(column)
        return df.select(*columns)

    @property
    def file_name_prefix(self) -> str:
        agency = self.filters.awarding_toptier_agency_code or "All"
        category = self.category.title
        monthly_type = self.monthly_type.title
        year = self.filters.fiscal_year or "(All)"
        return f"FY{year}_{agency}_{category}_{monthly_type}"

    def _validate_filters_for_monthly_type(self) -> None:
        """Special handling of the filters due to business logic, not technical limitations"""
        match self.monthly_type:
            case MonthlyType.DELTA:
                if self.filters.fiscal_year is not None:
                    raise ValueError(f"'fiscal_year' is not supported for monthly_type of '{MonthlyType.DELTA.value}'")
                if self.filters.delta_start_date is None:
                    raise ValueError(f"'delta_start_date' is required for monthly_type of '{MonthlyType.DELTA.value}'")
            case MonthlyType.FULL:
                if self.filters.fiscal_year is None:
                    raise ValueError(f"'fiscal_year' is required for monthly_type of '{MonthlyType.FULL.value}'")
                if self.filters.delta_start_date is not None:
                    raise ValueError(
                        f"'delta_start_date' is not supported for monthly_type of '{MonthlyType.FULL.value}'"
                    )
                if self.filters.debugging_end_date is not None:
                    raise ValueError(
                        f"'debugging_end_date' is not supported for monthly_type of '{MonthlyType.FULL.value}'"
                    )

    def _add_category_filter(self) -> None:
        match self.category:
            case AwardCategory.ASSISTANCE:
                category_filter = ~self.sf.col("is_fpds")
            case AwardCategory.CONTRACT:
                category_filter = self.sf.col("is_fpds")
            case _:
                raise NotImplementedError(f"Dynamic filters doesn't support category of '{self.category}'")

        self._dynamic_filters &= category_filter

    def _add_delta_filter(self) -> None:
        """
        Add delta-specific filters to limit results to only changed records.
        This is called only for DELTA downloads.
        """
        # Convert YYYY-MM-DD to date type for comparison
        delta_date = self.sf.to_date(self.sf.lit(self.filters.delta_start_date), "yyyy-MM-dd")

        # Filter for records modified since delta_start_date
        # This includes new records, updated records, and corrections
        delta_filter = self.sf.col("etl_update_date") >= delta_date

        # Optional upper bound used for debugging; the end date itself is excluded to match the Postgres logic
        if self.filters.debugging_end_date is not None:
            end_date = self.sf.to_date(self.sf.lit(self.filters.debugging_end_date), "yyyy-MM-dd")
            delta_filter &= self.sf.col("etl_update_date") < end_date

        self._dynamic_filters &= delta_filter

    def _build_file_names(self) -> list[str]:
        return [f"{self.file_name_prefix}_{self.filters.as_of_date}"]
