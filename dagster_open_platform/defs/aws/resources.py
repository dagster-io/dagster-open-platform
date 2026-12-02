import os
from collections.abc import Callable
from typing import Any

import boto3
import botocore.session
from botocore.credentials import CredentialProvider, CredentialResolver, RefreshableCredentials
from botocore.handlers import disable_signing
from dagster import Definitions
from dagster.components import definitions
from dagster_aws.s3 import S3Resource
from dagster_aws.utils import construct_boto_client_retry_config


class _AssumeRoleProvider(CredentialProvider):
    METHOD = "sts-assume-role"
    CANONICAL_NAME = "custom-sts-assume-role"

    def __init__(self, fetch: Callable[[], dict[str, str]]):
        super().__init__()
        self._fetch = fetch

    def load(self) -> RefreshableCredentials:
        return RefreshableCredentials.create_from_metadata(
            metadata=self._fetch(), refresh_using=self._fetch, method=self.METHOD
        )


class AssumeRoleS3Resource(S3Resource):
    """S3 resource that assumes ``role_arn`` and refreshes the credentials before they expire."""

    role_arn: str
    role_session_name: str = "dagster-workspace-replication"

    def sts_client(self) -> Any:
        """STS client built from the resource's own base credentials, not the shared default session."""
        return boto3.Session(
            profile_name=self.profile_name,
            aws_access_key_id=self.aws_access_key_id,
            aws_secret_access_key=self.aws_secret_access_key,
            aws_session_token=self.aws_session_token,
        ).client("sts", region_name=self.region_name)

    def get_client(self) -> Any:
        sts = self.sts_client()

        def assume_role() -> dict[str, str]:
            creds = sts.assume_role(
                RoleArn=self.role_arn,
                RoleSessionName=self.role_session_name,
                DurationSeconds=3600,
            )["Credentials"]
            return {
                "access_key": creds["AccessKeyId"],
                "secret_key": creds["SecretAccessKey"],
                "token": creds["SessionToken"],
                "expiry_time": creds["Expiration"].isoformat(),
            }

        botocore_session = botocore.session.get_session()
        botocore_session.register_component(
            "credential_provider", CredentialResolver([_AssumeRoleProvider(assume_role)])
        )
        client = boto3.Session(botocore_session=botocore_session).client(
            "s3",
            region_name=self.region_name,
            endpoint_url=self.endpoint_url,
            use_ssl=self.use_ssl,
            verify=self.verify,
            config=construct_boto_client_retry_config(self.max_attempts),
        )
        if self.use_unsigned_session:
            client.meta.events.register("choose-signer.s3.*", disable_signing)
        return client


@definitions
def defs():
    region = os.getenv("AWS_WORKSPACE_REPLICATION_REGION")
    role_arn = os.getenv("AWS_WORKSPACE_REPLICATION_ROLE_ARN")
    if role_arn:
        return Definitions(
            resources={"s3_resource": AssumeRoleS3Resource(region_name=region, role_arn=role_arn)}
        )
    return Definitions(resources={"s3_resource": S3Resource(region_name=region)})
