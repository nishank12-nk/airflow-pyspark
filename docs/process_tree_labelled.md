# Task A2: Process tree from the Airflow task to the PySpark job

Captured with `pstree -aspl <pid of sales_summary.py>` while the Spark job was held
(`--hold-seconds 300`). DAG: sales_pipeline, batch date 2026-12-06.
Raw capture: docs/process_tree.txt

## Labelled tree (PIDs from the capture)

systemd (1)                              init; started by the kernel
 systemd --user (3442)                   per-user service manager; started by systemd
  gnome-terminal- (311686)               terminal server; started by systemd --user
   bash (311694)                         interactive shell; started by gnome-terminal
    airflow standalone (662745)          parent of all Airflow services; started by me from the shell
     airflow scheduler (662776)          creates DAG runs and queues task instances
      airflow worker (662864)            LocalExecutor worker; forked by the scheduler, picks up the queued task
       airflow worker (665642)           task process; forked by the worker, runs the BashOperator code
        bash run_spark_job.sh (665645)   started by the BashOperator; wrapper script, args: 2026-12-06 300
         java SparkSubmit (665649)       started by the wrapper via spark-submit; Spark driver JVM, master local[2]
          python sales_summary.py (665716)  started by the JVM; runs my PySpark job code
           {python} (665721, 665782)     threads inside the Python process, not separate processes

## Notes

- The batch date and hold time travel unchanged down the whole chain
  (wrapper args -> SparkSubmit args -> Python args).
- Only one bash level is visible because bash replaces itself with the script
  when the BashOperator command is a single command.
- With master local[2] the two executor slots are threads inside the JVM, so there
  are no separate executor processes.
- The job uses no Python UDFs, so Spark starts no extra Python worker processes.

## Why both a Java and a Python process exist, and how they communicate

Spark itself is written in Scala/Java and runs on the JVM. PySpark is only a thin
Python API on top of it. spark-submit therefore starts the JVM first. The JVM then
starts the Python script as its child process (the PythonRunner step), which is why
python appears below java in the tree.

They talk over Py4J on a local TCP socket. The JVM opens a Py4J gateway server on a
random localhost port and gives the port and an authentication secret to the Python
process through environment variables. Python connects as a client. Each DataFrame
call in the script (read.parquet, join, groupBy, write) is sent to the JVM as a method
call. The JVM does the real work and the data stays inside the JVM; Python only holds
references and receives small results, such as a row count, back over the socket.
