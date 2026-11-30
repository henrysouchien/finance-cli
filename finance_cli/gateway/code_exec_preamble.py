"""Finance prelude for the gateway's code-execution kernel.

The gateway's kernel runner owns plot capture. This prelude adds only what
CashNerd needs in a cell: `/app` (the sandbox image's baked
`finance_cli.advisory`) first on `sys.path`, `numpy_financial` as `npf` where
installed, and the `_finance` bridge client. The runner executes the prelude in
its own namespace and copies only top-level plain assignments into the cell's
namespace, so every name a cell may use is bound by assignment here.
"""

from __future__ import annotations


ADVISORY_SYSPATH_PROLOGUE = (
    "import sys\n"
    "if '/app' in sys.path:\n"
    "    sys.path.remove('/app')\n"
    "sys.path.insert(0, '/app')\n"
)


FINANCE_PRELUDE = (
    ADVISORY_SYSPATH_PROLOGUE
    + "import importlib.util as _importlib_util\n"
    "npf = (\n"
    "    __import__('numpy_financial')\n"
    "    if _importlib_util.find_spec('numpy_financial') is not None\n"
    "    else None\n"
    ")\n"
    "from finance_client import FinanceClient\n"
    "_finance = FinanceClient()\n"
)
