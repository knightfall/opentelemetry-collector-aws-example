# Local AWS contracts

T31 covers [V03](../testing/scenarios.md#v03-emulator-contracts) on Linux amd64. Use Node 24, `uv`, Python 3.12+ and `dpkg-deb`. From the checkout run the following commands.

```sh
npm ci
bash tools/setup-emulators.sh
npm run test:emulator
```

The [installer](../../tools/setup-emulators.sh) extracts a checksum-pinned [AWS Emulator Debian package](https://docs.aws.amazon.com/emulator/latest/userguide/versioning.html) and installs [MiniStack](https://pypi.org/project/ministack/1.6.3/) in a dedicated virtual environment. Set `OTEL_EMULATOR_ROOT` to relocate both. The tests check versions and the AWS binary digest and use temporary state. Each server listens only on a literal loopback address. The clients use synthetic credentials and explicit SDK endpoints. AWS Emulator runs with telemetry and request authentication off. Its private, per-run TLS certificate authenticates the local server. No probe evaluates IAM authorization.

The [capability matrix](../../tests/fixtures/capabilities.json) records the observed service behavior. A change to either emulator requires a fresh run and review of differences. AWS Emulator is the primary local contract target. MiniStack is an independent comparison. A changed API response, a missing resulting record, or a transport error does not establish coverage. The [probes](../../tests/emulator/probes.ts) compare historical and current versions, exercise a conditional write conflict and verify metric and EBS readback. The first conditional test needs an active DynamoDB table. Wait for it before making claims.

EC2 control-plane readback cannot prove real block capacity, the gp3 modification interval or XFS growth. A successful SSM parameter read cannot prove Run Command delivery. T33 owns the disposable VM exercises. T38 owns the managed-service tests and account-specific permissions.
