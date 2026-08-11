#!/bin/bash

# --- Configuration ---
PYTHON_VERSION="3.12.0"
VENV_NAME=".pyenv_test_env"

# 1. Identify the 'data_products' folder (where this script is)
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

# 2. Identify 'ucp-analytics' (the parent of the parent)
# Level 1 up: Databricks/
# Level 2 up: ucp-analytics/
PARENT_DIR=$(dirname $(dirname "$SCRIPT_DIR"))
VENV_PATH="$PARENT_DIR/$VENV_NAME"

echo "📂 New data_products directory: $SCRIPT_DIR"
echo "🏠 Target Venv location: $VENV_PATH"

# --- Java Check ---
if ! command -v java &> /dev/null; then
    echo "❌ Error: Java not found."
    exit 1
fi

# --- Java Configuration (PySpark 4.0 / Java 21-LTS or 17) ---
# We use the dynamic lookup so you don't have to hardcode paths
export JAVA_HOME=$(/usr/libexec/java_home -v 21 2>/dev/null || /usr/libexec/java_home -v 17)
export PATH="$JAVA_HOME/bin:$PATH"
# overwrite SPARK_HOME to ensure we use the pip-installed version of PySpark, not already setup Spark environment
unset SPARK_HOME # Ensure we use the pip-installed version

# Verify it's actually working inside the script
echo "☕ Using Java from: $JAVA_HOME"
java -version

# --- Python & Venv Setup ---
pyenv install -s $PYTHON_VERSION
pyenv local $PYTHON_VERSION

# --- Virtual Env Management ---
if [ ! -d "$VENV_PATH" ]; then
    echo "📦 Creating fresh venv in $VENV_PATH..."
    python -m venv "$VENV_PATH"
    FIRST_INSTALL=true
else
    echo "✅ Venv already exists in $VENV_PATH"
    FIRST_INSTALL=false
fi

echo "🔌 Activating Venv..."
source "$VENV_PATH/bin/activate"


# --- Smart Installation ---
# We only run the heavy pip install if it's a new venv or if requirements changed
if [ "$FIRST_INSTALL" = true ]; then
    pip install --upgrade pip

    echo "⚙️ Performing Initial Setup..."

    echo "Installing test packages from $SCRIPT_DIR/requirements-test.txt"
    pip install -r "$SCRIPT_DIR/requirements-test.txt"
else
    echo "🏃 Skipping install (Environment already initialized). Use 'rm -rf $VENV_NAME' to force a refresh."
fi

# --- Run Tests ---
echo "🚀 Running Tests..."
# Adding the parent of Databricks to PYTHONPATH so your full imports work
export PYTHONPATH="$PARENT_DIR:$PYTHONPATH"

# If you run './run_tests.sh ./Databricks/data_products/tests/test_file.py', it will only run that file.
# If you run it without arguments, it runs everything in the folder.
pytest "${@:-$SCRIPT_DIR/tests}"

# OR Run pytest (with -W ignore to hide those deprecation warnings that are not relevant to your tests)
# pytest -W ignore "$SCRIPT_DIR/tests"
