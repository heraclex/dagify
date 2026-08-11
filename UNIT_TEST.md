# 🧪 Local Unit Testing Guide

Welcome to the Dagify testing suite. Follow the links below based on your operating system to get started.

## 📌 Table of Contents

* [Test Environment Setup Summary](#test-environment-setup-summary)
* [Setup for Mac Users (M1/M2/M3)](#setup-for-mac-users-m1m2m3)
* [Setup for Windows Users (WSL2 - Recommended)](#setup-for-windows-users-wsl2-recommended)
* [Setup for Windows Users (Native - Legacy)](#setup-for-windows-users-native-legacy)
* [Common Troubleshooting (All Users)](#common-troubleshooting-all-users)
* [Understanding the Test Architecture](#understanding-the-test-architecture)

-----

<a id="test-environment-setup-summary"></a>
## Test Environment Setup Summary
| Feature | Mac (M1/M2/M3) | Windows (Native) | Windows (WSL2) |
| :--- | :--- | :--- | :--- |
| **Java Version** | Zulu 21 (arm64) | Zulu 21 (.msi) | OpenJDK 21 (apt) |
| **Spark Engine** | PySpark 3.5+ | PySpark 3.5+ + Winutils | PySpark 3.5+ |
| **Script to Run** | `run_tests.sh` | PowerShell manual | `run_tests.sh` |
| **Stability** | ⭐⭐⭐⭐⭐ | ⭐⭐ | ⭐⭐⭐⭐⭐ |


-----



<a id="setup-for-mac-users-m1m2m3"></a>
## 🍎 Setup for Mac Users (M1/M2/M3)

Mac users can use the automated shell script or install dependencies manually.

### 1. Prerequisites

* **pyenv**: For managing Python versions. 
    ```bash
    brew install pyenv
    ```
* **Java 17 or 21 (Zulu or OpenJDK)**: Required for PySpark compatibility.
    ```bash
    brew install --cask zulu@21 
    # or brew install --cask zulu@17
    ```

### 2. Manual Setup

```bash
# Create virtual environment
python -m venv .venv
source .venv/bin/activate

# Install dependencies
pip install -e ".[dev]"

# Run tests
pytest
```

### 3. Using run_tests.sh (if available)

```bash
chmod +x run_tests.sh
./run_tests.sh
```

> **Note:** The first run will take 2–5 minutes to build the virtual environment. Subsequent runs will be nearly instantaneous.

-----

<a id="setup-for-windows-users-wsl2-recommended"></a>
## 🐧 Setup for Windows Users (WSL2 - Recommended)

This is the most stable way to run PySpark on Windows as it uses a real Linux kernel.

### 1. Prerequisites

- Open PowerShell as Admin: `wsl --install` (Restart your computer if required).
- Open the **Ubuntu** app from your Start menu and set up your username/password. 
- Install Java in your Ubuntu terminal:
  ```bash
  sudo apt update && sudo apt upgrade -y
  # Install Python and Java 21
  sudo apt install python3-pip python3-venv openjdk-21-jdk -y
  ```

### 2. Execution

Navigate to your project folder within the Ubuntu terminal and run:

```bash
# Create virtual environment
python3 -m venv .venv
source .venv/bin/activate

# Install and test
pip install -e ".[dev]"
pytest
```

-----

<a id="setup-for-windows-users-native-legacy"></a>
## 🪟 Setup for Windows Users (Native - Legacy)

- Running PySpark on Windows requires a few extra steps to emulate the Hadoop environment.
- Only use this if you cannot use WSL2. This requires manual "Winutils" configuration.

### 1. Prerequisites

  * **Java 21 or 17**: Install Zulu 21 or 17 Windows MSI.
  * **Hadoop Binaries**: Download `winutils.exe` and `hadoop.dll` (for Hadoop 3.3 or 3.5) from a trusted repo like [cdarlint/winutils](https://github.com/cdarlint/winutils) to `C:\hadoop\bin`. 
  * **Env Vars**: Set `HADOOP_HOME` to `C:\hadoop` and add `%HADOOP_HOME%\bin` to your `PATH`.
  * **Git Bash**: Recommended to run shell scripts, or use PowerShell.

### 2. Execution with PowerShell

```powershell
# 1. Create and Activate Venv
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# 2. Set Environment Variables
$env:JAVA_HOME = "C:\Program Files\Zulu\zulu-21" # Adjust path
$env:PYTHONPATH = "$PWD"
$env:SPARK_HOME = "" # Ensure this is empty

# 3. Install & Run
pip install -e ".[dev]"
pytest tests/
```

### 3. Common Windows Errors

| Error | Solution |
| :--- | :--- |
| **`java.io.IOException: Could not locate executable null\bin\winutils.exe`** | Your `HADOOP_HOME` is not set or the `bin` folder is missing `winutils.exe`. |
| **`PermissionError: [WinError 5]`** | Run your Terminal/PowerShell as **Administrator**. Spark needs permission to create local temp directories. |
| **`Python was not found`** | Ensure Python is added to your Windows `PATH` during installation. |


-----



<a id="common-troubleshooting-all-users"></a>
## 🛠 Common Troubleshooting (All Users)

### ❌ TypeError: 'JavaPackage' object is not callable

**Cause:** Spark cannot find the Java bridge or is using an incompatible `SPARK_HOME`.
**Fix:** Run `unset SPARK_HOME` (Mac/Linux) or `$env:SPARK_HOME=""` (Windows) and ensure your `JAVA_HOME` points to a compatible version.

### ❌ ValueError: numpy.dtype size changed (88 vs 96 bytes)

**Cause:** Binary conflict between older Pandas and newer NumPy.
**Fix:** Ensure you are using compatible versions of Pandas and NumPy. Run `pip install --upgrade pandas numpy`.

### ❌ Java Gateway exited before sending its port

**Cause:** Java version mismatch.
**Fix:** Ensure `java -version` returns a compatible version (17 or 21).


-----


<a id="understanding-the-test-architecture"></a>
## 🏗 Understanding the Test Architecture

Our testing suite uses **Pytest** with a specialized `conftest.py` to provide a local PySpark environment.

### Fixtures
* **`spark` Fixture**: Provides a local Spark session configured for testing.

### Writing a New Test
Always inject the `spark` fixture into your test functions.

```python
# ✅ Correct Style
def test_my_transformer(spark):
    df = spark.createDataFrame([("example",)], ["col1"])
    # ... test logic ...
```


-----


## 🧹 Cleaning the Environment
If you update dependencies or encounter strange errors, wipe the environment and start fresh:

```bash
# Remove virtual environment
rm -rf .venv

# Recreate
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```


-----

## ✴️ Run Specific Tests
Pytest automatically discovers and runs `conftest.py` to initialize fixtures.

### 1. Running Specific Tests

* **Run all tests:**
    ```bash
    pytest
    ```
* **Run a specific folder:**
    ```bash
    pytest tests/components/ -v
    ```
* **Run a specific file:**
    ```bash
    pytest tests/test_linear_pipeline.py -v
    ```
* **Run a specific class:**
    ```bash
    pytest tests/test_linear_pipeline.py::TestDataPipeline
    ```
* **Run a specific test method:**
    ```bash
    pytest tests/test_linear_pipeline.py::TestDataPipeline::test_pipeline_creation
    ```
* **Run tests by keyword:**
    ```bash
    pytest -k "Transformer"
    ```

### 2. Why `conftest.py` Always Runs
In `pytest`, any file named `conftest.py` is automatically discovered and executed for every test in its directory (and subdirectories). 

* **For Fixtures:** The `spark` fixture has `scope="session"`, so it's created once and reused for all tests in that run.

### 3. Key Takeaway

| Goal | Command |
| :--- | :--- |
| **Run Everything** | `pytest` |
| **Specific Folder** | `pytest tests/folder/ -v` |
| **Specific File** | `pytest tests/test_file.py` |
| **Specific Class** | `pytest tests/test_file.py::ClassName` |
| **By Keyword** | `pytest -k "keyword"` |

> **Note:** The `conftest.py` logic is global. Even if you run a single test, your Spark session will be initialized automatically.

## 🎉 Happy Testing!