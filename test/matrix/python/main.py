"""Runs the suite of the transport in MATRIX_TRANSPORT, see ../PROTOCOL.md."""
from common import OVER_GRPC
from harness import run

if OVER_GRPC:
    import suite_grpc  # noqa: F401
else:
    import suite  # noqa: F401
run()
