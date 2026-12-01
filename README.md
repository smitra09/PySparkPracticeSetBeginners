# PySpark Practice Set

This workspace contains standalone PySpark examples for practicing Spark DataFrame and SQL operations. The exercises use small local CSV, JSON, and text files so they can be run without connecting to a remote Spark cluster.

The scripts covered here currently live under `.venv/lib/python3.10/scripts`, with their input files under `.venv/lib/python3.10/resources`.

## What the exercises cover

- `select_statement/`: selecting columns, filtering rows, and handling null values.
- `functions/`: string, date, numeric, conditional, and aggregate functions.
- `joins/`: inner, outer, and left joins, plus unions and grouped results.

The root workspace also contains other work areas; this README focuses on the standalone PySpark exercises above.

## Local requirements

The current local environment uses:

- Python 3.10
- PySpark 4.0.0
- Java 17

Check the installed versions with:

```bash
python --version
python -c "import pyspark; print(pyspark.__version__)"
java -version
```

## Run a script

Run commands from the workspace root. Activate the existing virtual environment and expose its site-packages directory on `PYTHONPATH`:

```bash
source .venv/bin/activate
export PYTHONPATH="$PWD/.venv/lib/python3.10/site-packages"
```

Then run an individual exercise:

```bash
python .venv/lib/python3.10/scripts/select_statement/Q1.py
python .venv/lib/python3.10/scripts/functions/Q2_substring.py
python .venv/lib/python3.10/scripts/joins/JQ1.py
```

Each script starts a local Spark session, reads its input from the bundled resources directory, prints its result, and stops the Spark session. The data paths are resolved relative to each script, so run commands from the workspace root and do not edit the resource paths.

To run every `.py` script in one category:

```bash
for script in .venv/lib/python3.10/scripts/select_statement/*.py; do
  python "$script"
done
```

Replace `select_statement` with `functions` or `joins` to run a different category. Each script starts its own Spark session, so running all exercises may take several minutes.

## Notes

- A local Java installation is required by Spark. If Spark cannot start, verify `java -version` and that Java is available on `PATH`.
- If Python reports `No module named pyspark`, confirm the virtual environment is activated and that `PYTHONPATH` is set as shown above.
- The scripts and resources currently reside inside `.venv`, which is normally reserved for installed packages and can be deleted when recreating an environment. Preserve these files before replacing or removing `.venv`.
