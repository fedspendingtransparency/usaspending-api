########################################################################################################################
# LOCAL runtime env configuration
# - Inherits all defaults from DefaultConfig in default.py
# - Overrides any default config variables with local runtime env specific values
# - Users may override local config vars values declared here by putting values in a git-ignored .env file alongside
#   docker-compose.yml
# - Set config variables to DefaultConfig.USER_SPECIFIC_OVERRIDE where there is expected to be a
#   user-provided a config value for a variable (e.g. in the ../.env file)
########################################################################################################################
from typing import Any, ClassVar

from pydantic import model_validator
from pydantic.types import SecretStr

from usaspending_api.config.envs.default import _PROJECT_ROOT_DIR, DefaultConfig
from usaspending_api.config.utils import (
    FACTORY_PROVIDED_VALUE,
    USER_SPECIFIC_OVERRIDE,
    eval_default_factory_from_root_validator,
)


class LocalConfig(DefaultConfig):
    """Config for a local runtime environment, which inherits and overrides from DefaultConfig

    See Also:
        Attributes inherited from or overridden from ``DefaultConfig``

    Attributes:
        RUSTFS_ACCESS_KEY: Access key for accessing S3 object data stored locally via RustFS
        RUSTFS_SECRET_KEY: Secret key for accessing S3 object data stored locally via RustFS
        S3_DATA_DIR: Where docker persists "object data" for S3 objects stored locally
            - Should point to a path where data can be persistend beyond docker restarts,
              outside of the git source repository
    """

    # ==== [Global] ====
    ENV_CODE: ClassVar[str] = "lcl"

    # Common credentials to share across services for convenience / ease on remembering
    _USASPENDING_USER: SecretStr = "usaspending"
    _USASPENDING_PASSWORD: SecretStr = "usaspender"

    # ==== [Postgres USAS] ====
    USASPENDING_DB_USER: str = _USASPENDING_USER
    USASPENDING_DB_PASSWORD: SecretStr = _USASPENDING_PASSWORD

    # Change to host.docker.internal if you are running a local Postgres. Otherwise leave as-is, so
    # Docker will use the Postgres created by Compose.
    USASPENDING_DB_HOST: str = "usaspending-db"
    USASPENDING_DB_PORT: str = "5432"

    # ==== [Postgres Broker] ====
    # These values match the USAspending values above because the test suite will create a new Broker DB on the same
    # container as the USAspending DB
    BROKER_DB_USER: str | None = "usaspending"
    BROKER_DB_PASSWORD: SecretStr | None = "usaspender"

    # Change to host.docker.internal if you are running a local Postgres. Otherwise leave as-is, so
    # Docker will use the Postgres created by Compose.
    BROKER_DB_HOST: str | None = "usaspending-db"
    BROKER_DB_PORT: str | None = "5432"

    # ==== [Elasticsearch] ====
    # Where to connect to elasticsearch.
    ES_SCHEME: str = "http"
    ES_HOST: str = "usaspending-es"
    ES_PORT: str = "9200"

    # ==== [Spark] ====
    # Sensible defaults to underneath the project root dir. But look in .env for overriding of these
    SPARK_SQL_WAREHOUSE_DIR: str = str(_PROJECT_ROOT_DIR / "spark-warehouse")
    HIVE_METASTORE_DERBY_DB_DIR: str = str(_PROJECT_ROOT_DIR / "spark-warehouse" / "metastore_db")

    # ==== [S3] ====
    RUSTFS_HOST: str = "usaspending-s3"
    # Changing RustFS ports from defaults. Known to have port conflicts with proxies on developer laptops
    RUSTFS_PORT: str = "10001"
    RUSTFS_CONSOLE_PORT: str = "10002"
    RUSTFS_ACCESS_KEY: SecretStr = _USASPENDING_USER  # likely overridden in .env
    RUSTFS_SECRET_KEY: SecretStr = _USASPENDING_PASSWORD  # likely overridden in .env
    # Should point to a path where data can be persistend beyond docker restarts, outside of the git source repository
    S3_DATA_DIR: str = USER_SPECIFIC_OVERRIDE

    # ==== [AWS] ====
    # In local dev env, default to NOT using AWS.
    # - For S3, RustFS will be used, and the AWS Endpoints defaulted below  will be used by RustFS to connect to "S3"
    #   locally.
    # - If you want to connect to AWS from your local dev env setup, for S3 as the backing object store of data,
    #   set this to True, and change the AWS endpoints/region to that of the targeted AWS account
    # - Then you MUST set your AWS creds (access/secret/token) by way of setting AWS_PROFILE env var (e.g. in your
    #   .env file)
    USE_AWS: bool = False
    AWS_ACCESS_KEY: SecretStr = RUSTFS_ACCESS_KEY
    AWS_SECRET_KEY: SecretStr = RUSTFS_SECRET_KEY
    AWS_PROFILE: str | None = None
    SPARK_S3_BUCKET: str = "data"
    BULK_DOWNLOAD_S3_BUCKET_NAME: str = "bulk-download"
    MONTHLY_DOWNLOAD_S3_BUCKET_NAME: str = "monthly-download"
    DATABASE_DOWNLOAD_S3_BUCKET_NAME: str = "dti-usaspending-db"
    DELETED_TRANSACTION_JOURNAL_FILES: str = "deleted-records"

    # Since this config values is built by composing others, we want to late/lazily-evaluate their values,
    # in case the declared value is overridden by a shell env var or .env file value
    AWS_S3_ENDPOINT: str | None = FACTORY_PROVIDED_VALUE  # See below validator-based factory

    @model_validator(mode="before")
    def _AWS_S3_ENDPOINT_factory(cls, values: dict[str, Any]) -> dict[str, Any]:
        # Merge defaults into values
        default_fields = {name: field.default for name, field in cls.model_fields.items()}
        merged_values = {**default_fields, **values}

        def factory_func() -> str:
            return merged_values["RUSTFS_HOST"] + ":" + merged_values["RUSTFS_PORT"]

        return eval_default_factory_from_root_validator(cls, values, "AWS_S3_ENDPOINT", factory_func)

    AWS_STS_ENDPOINT: str = ""
