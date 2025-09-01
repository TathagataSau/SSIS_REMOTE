import winrm
from dagster import job, op, Definitions

# 🔹 Replace with your remote machine details
REMOTE_HOST = "http://<REMOTE_IP>:5985/wsman"  # example: http://192.168.1.50:5985/wsman
USERNAME = None  # For Windows Auth (current user), leave None
PASSWORD = None  # Not needed if using integrated auth
REMOTE_SCRIPT = r"C:\Scripts\RunSsisFile.ps1"
PACKAGE_PATH = r"C:\Users\tatha\source\repos\SalesDataPipeline\SalesDataPipeline\Load_Sales_Data.dtsx"


@op
def run_ssis_op(context):
    # Build PowerShell command
    ps_command = f'powershell -ExecutionPolicy Bypass -File "{REMOTE_SCRIPT}" -PackagePath "{PACKAGE_PATH}"'

    # Create WinRM session (default to NTLM auth)
    session = winrm.Session(
        REMOTE_HOST,
        auth=(USERNAME, PASSWORD) if USERNAME and PASSWORD else None
    )

    result = session.run_cmd(ps_command)

    if result.status_code != 0:
        context.log.error(f"Failed to run SSIS package. Error: {result.std_err.decode()}")
        raise Exception("SSIS execution failed")

    context.log.info(f"SSIS package executed successfully:\n{result.std_out.decode()}")


@job
def sales_pipeline_job():
    run_ssis_op()


defs = Definitions(
    jobs=[sales_pipeline_job]
)

