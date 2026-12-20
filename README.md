# fault-tolerant-key-value-store
Fault-tolerant replicated key-value store in Python with Raft-based consensus, Lamport clocks, failure detection and gRPC, run as a 5-node Docker cluster.

## Development setup

Needs Python 3.11 or newer. Run from the repo root.

Git Bash:

```bash
python -m venv .venv
source .venv/Scripts/activate
python -m pip install -r requirements.txt
export PYTHONPATH="$(pwd -W);$(pwd -W)/common/generated"
python scripts/check_setup.py
python -m pytest
```

PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
$env:PYTHONPATH = "$PWD;$PWD\common\generated"
python scripts\check_setup.py
python -m pytest
```

Activate the venv and set PYTHONPATH again in every new terminal. pytest does
not need PYTHONPATH: pytest.ini sets it. See docs/CONTRACT.md for why.

After changing proto/kv.proto, regenerate the gRPC code with
`bash scripts/gen_proto.sh` and commit the generated files too.
