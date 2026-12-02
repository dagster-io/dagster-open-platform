import re
from datetime import UTC, datetime, timedelta
from unittest import mock

from botocore.awsrequest import AWSResponse
from dagster_open_platform.defs.aws import resources

ROLE_ARN = "arn:aws:iam::123456789012:role/test"


def _fake_sts(ttls: list[timedelta]) -> mock.MagicMock:
    sts = mock.MagicMock()
    expirations = iter(ttls)

    def assume_role(**_kwargs):
        n = sts.assume_role.call_count
        return {
            "Credentials": {
                "AccessKeyId": f"AK{n}",
                "SecretAccessKey": f"SK{n}",
                "SessionToken": f"TOK{n}",
                "Expiration": datetime.now(UTC) + next(expirations),
            }
        }

    sts.assume_role.side_effect = assume_role
    return sts


def _put_and_capture_access_key(client) -> str:
    """Send a PutObject without hitting the network; return the access key it was signed with."""
    signed_with: list[str] = []

    def capture(request, **_kwargs):
        match = re.search(r"Credential=([^/]+)/", request.headers["Authorization"].decode())
        assert match
        signed_with.append(match.group(1))
        raw = mock.MagicMock()
        raw.stream.return_value = [b""]
        return AWSResponse(request.url, 200, {}, raw)

    client.meta.events.register("before-send.s3.PutObject", capture)
    client.put_object(Bucket="bucket", Key="key", Body=b"body")
    return signed_with[0]


def test_assume_role_s3_resource_refreshes_expiring_credentials():
    # 5 minutes is inside botocore's refresh window, so the next request must re-assume the role
    sts = _fake_sts([timedelta(minutes=5), timedelta(hours=1)])
    with mock.patch.object(resources.AssumeRoleS3Resource, "sts_client", return_value=sts):
        client = resources.AssumeRoleS3Resource(
            region_name="us-west-2", role_arn=ROLE_ARN
        ).get_client()

        assert _put_and_capture_access_key(client) == "AK2"
        assert sts.assume_role.call_count == 2
        assert sts.assume_role.call_args.kwargs["RoleArn"] == ROLE_ARN
        assert client.meta.region_name == "us-west-2"


def test_assume_role_s3_resource_reuses_fresh_credentials():
    sts = _fake_sts([timedelta(hours=1)])
    with mock.patch.object(resources.AssumeRoleS3Resource, "sts_client", return_value=sts):
        client = resources.AssumeRoleS3Resource(
            region_name="us-west-2", role_arn=ROLE_ARN
        ).get_client()

        assert _put_and_capture_access_key(client) == "AK1"
        assert sts.assume_role.call_count == 1


def test_assume_role_s3_resource_passes_client_settings_through():
    sts = _fake_sts([timedelta(hours=1)])
    with mock.patch.object(resources.AssumeRoleS3Resource, "sts_client", return_value=sts):
        client = resources.AssumeRoleS3Resource(
            region_name="us-west-2",
            role_arn=ROLE_ARN,
            endpoint_url="http://localhost:4566",
        ).get_client()

        assert client.meta.endpoint_url == "http://localhost:4566"


def test_assume_role_s3_resource_sts_uses_resource_profile():
    resource = resources.AssumeRoleS3Resource(
        region_name="us-west-2", role_arn=ROLE_ARN, profile_name="replicator"
    )
    with mock.patch.object(resources.boto3, "Session") as session_cls:
        resource.sts_client()

        assert session_cls.call_args.kwargs["profile_name"] == "replicator"
        session_cls.return_value.client.assert_called_once_with("sts", region_name="us-west-2")
