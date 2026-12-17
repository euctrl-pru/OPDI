"""All settings together, and the two environments: :class:`OPDIConfig`."""

import os
from dataclasses import dataclass, field, replace
from typing import Optional

from opdi.config.adsc import AdscConfig
from opdi.config.cleaning import CleaningConfig
from opdi.config.detection import DetectionConfig
from opdi.config.events import EventConfig
from opdi.config.h3 import H3Config
from opdi.config.ingestion import IngestionConfig
from opdi.config.project import ProjectConfig
from opdi.config.segmentation import SegmentationConfig
from opdi.config.spark import SparkConfig
from opdi.coverage import CoverageConfig

#: The warehouse of the ``opensky`` environment when nothing else is named:
#: the storage prefix under which each release has its own folder.
OPENSKY_DEFAULT_WAREHOUSE = "s3a://eurocontrol/opdi"

#: Spark settings of the ``opensky`` cluster beyond memory and cores, each
#: measured on the worldwide day 2026-06-14 (the processing speed note of the portal,
#: settings_tests.csv). None changes the results.
OPENSKY_CLUSTER_SETTINGS = {
    # Parts of a shuffle: 104 (4 per core of the 13 executors) instead of
    # Spark's 200. Step 04 keeps every event family in 200 parts each, most
    # of them tiny (the median one ran 0.4 s); with 104 it took 1,507 and 1,506 s
    # instead of 1,662 and 1,692 s on 13 executors (-10%, 33,600 instead of
    # 35,750 to 36,250 executor-seconds). Steps 03, 04b and 09 unchanged.
    # Step 02 uses 416 (OPENSKY_STEP_SETTINGS).
    "spark.sql.shuffle.partitions": "104",
    # What Spark writes to the executors' local disks (shuffle files, spilled
    # data, saved blocks) is compressed with zstd instead of Spark's default
    # lz4. The same shuffle of one file of reports of 2026-07-24 (750,597
    # rows) wrote 58.0 MB with zstd and 73.7 MB with lz4 (-21%), in the same
    # time on one machine. Compression is lossless: the rows read back are
    # the rows written.
    "spark.io.compression.codec": "zstd",
    # Executors lost to the container's memory limit count as failures of
    # the tasks and stages they ran; Spark's default of 4 attempts let one run
    # of step 04b fail. 8 gives room for losses that do not repeat.
    "spark.task.maxFailures": "8",
    "spark.stage.maxConsecutiveAttempts": "8",
    # A failed task is retried on another executor: the events step failed
    # twice when all eight attempts of one task went to the same dying executor.
    "spark.excludeOnFailure.enabled": "true",
    "spark.excludeOnFailure.task.maxTaskAttemptsPerExecutor": "1",
    # Storage. Hadoop's defaults retry a request 5 times and give up on one
    # after 60 s; the study settings used earlier (10 retries, 600 s) left a
    # stalled request hanging for ten minutes. Here: 10 retries, a request
    # given up after 120 s, and throttling ("503: please reduce your request
    # rate") retried 20 times with a pause that starts at 1 s and doubles.
    "spark.hadoop.fs.s3a.attempts.maximum": "10",
    "spark.hadoop.fs.s3a.retry.limit": "10",
    "spark.hadoop.fs.s3a.retry.interval": "2s",
    "spark.hadoop.fs.s3a.retry.throttle.limit": "20",
    "spark.hadoop.fs.s3a.retry.throttle.interval": "1s",
    "spark.hadoop.fs.s3a.connection.request.timeout": "120s",
    # Every file written to S3 was first written to the executor's local disk
    # and uploaded from there (fs.s3a.fast.upload.buffer=disk, Hadoop's
    # default): about 35 GB per day for the reports, the tracks and the
    # cleaned tracks. It is now held in memory outside the Java heap while it
    # is uploaded. Parts of 32 MB with two waiting per file bound this at
    # about 100 MB per file being written, about 200 MB per executor with its
    # two tasks, inside the 2,560 MB an executor has outside the heap. A file
    # can still be 320 GB (10,000 parts).
    "spark.hadoop.fs.s3a.fast.upload.buffer": "bytebuffer",
    "spark.hadoop.fs.s3a.multipart.size": "32M",
    "spark.hadoop.fs.s3a.fast.upload.active.blocks": "2",
    # Record the memory of each executor's processes (Java and Python) with
    # each stage, so that the event log shows how close a step comes to the
    # container's limit. Read from /proc; no measurable cost.
    "spark.executor.processTreeMetrics.enabled": "true",
}

#: Spark settings of single steps of the ``opensky`` cluster, set by
#: :func:`opdi.periodrun.run_day_step` for the time of the step only (see
#: :attr:`SparkConfig.step_settings`). Measured on the worldwide day
#: 2026-06-14 (the processing speed note of the portal, partition_tests.csv).
OPENSKY_STEP_SETTINGS = {
    # Step 02 sorts the reports of each aircraft for its window functions.
    # With 104 parts each part held about 420 MB of compressed shuffle data,
    # more than a task's share of memory: the step spilled 166 GB to the
    # executors' local disks and took 1,630 and 1,596 s. With 416 parts it
    # spilled nothing and took 1,484 and 1,446 s (-9%, 36,300 instead of
    # 38,700 executor-seconds); 208 parts were as fast (1,468 and 1,449 s)
    # but left 0.9 GiB of the 13.5 GiB container instead of 1.9 GiB at the
    # peak, 832 parts were slower (1,521 s). The tracks were the same row for
    # row. Step 02a does not spill with 104 parts and is slower with 416
    # (842 and 837 s against 706 and 727 s), so it keeps the session's 104.
    "02": {"spark.sql.shuffle.partitions": "416"},
}

#: Environment variable that names the warehouse of the ``opensky``
#: environment.
WAREHOUSE_VARIABLE = "OPDI_WAREHOUSE"


def _worldwide_warehouse(declared_warehouse_path: str) -> str:
    """Where a worldwide run writes in the ``local`` environment.

    That environment keeps its European tables at the declared path, so a
    worldwide run writes beside them, at the declared path followed by
    ``-world``. The ``opensky`` environment does not use this rule: there the
    coverage does not change the warehouse, and the coverage marker (a small
    table that records which coverage built a warehouse) refuses to mix the
    two.
    """
    return declared_warehouse_path.rstrip("/") + "-world"


@dataclass
class OPDIConfig:
    """Every setting of the pipeline, one group per field.

    Build it with :meth:`for_environment`, then change single fields, for
    example::

        config = OPDIConfig.for_environment("opensky")
        config.events = EventConfig.legacy()
    """

    project: ProjectConfig = field(default_factory=ProjectConfig)
    """Where the tables are kept."""
    spark: SparkConfig = field(default_factory=SparkConfig)
    """The Spark session."""
    h3: H3Config = field(default_factory=H3Config)
    """The H3 resolutions."""
    ingestion: IngestionConfig = field(default_factory=IngestionConfig)
    """Sources of the reports and reference data (step 01, part of step 00)."""
    cleaning: CleaningConfig = field(default_factory=CleaningConfig)
    """Trajectory cleaning (step 02a)."""
    adsc: AdscConfig = field(default_factory=AdscConfig)
    """ADS-C as a second source (step 01b, off by default)."""
    detection: DetectionConfig = field(default_factory=DetectionConfig)
    """Departure and destination airports (step 03)."""
    events: EventConfig = field(default_factory=EventConfig)
    """Flight events and measurements (step 04)."""
    segmentation: SegmentationConfig = field(default_factory=SegmentationConfig)
    """Track building (step 02)."""
    coverage: CoverageConfig = field(default_factory=CoverageConfig)
    """Worldwide or a bounding box."""

    @classmethod
    def for_environment(
        cls,
        env: str = "opensky",
        worldwide: bool = True,
        warehouse: Optional[str] = None,
    ) -> "OPDIConfig":
        """Create the configuration of one environment.

        Where the ``opensky`` environment writes is decided by one setting,
        the warehouse: the ``warehouse`` argument if given, else the
        ``OPDI_WAREHOUSE`` environment variable if set, else
        ``s3a://eurocontrol/opdi``. The same rule holds for both coverages.
        The tables of the release then go to ``<warehouse>/v2.0.0`` (see
        :attr:`ProjectConfig.release_root`).

        Args:
            env: Environment name: ``"opensky"`` (the OpenSky cluster, the
                default) or ``"local"`` (one machine).
            worldwide: Process the whole world (the default). Pass ``False``
                to keep only positions inside the European box
                (``EUROPE_BBOX``). In ``local`` a worldwide run writes to the
                declared warehouse path followed by ``-world``.
            warehouse: The warehouse to use. It replaces the environment's
                declared path in every environment.

        Returns:
            The configuration.
        """
        if env == "local":
            # Local testing environment
            config = cls(
                project=ProjectConfig(
                    project_name="opdi_local",
                    warehouse_path="./data/warehouse",
                ),
                spark=SparkConfig(
                    app_name="OPDI Pipeline - Local",
                    driver_memory="4G",
                    executor_memory="4G",
                    executor_instances="1",
                    dynamic_allocation_max_executors="2",
                    iceberg_jar_path="",  # set by hand when Iceberg is used
                ),
            )
        elif env == "opensky":
            # The OpenSky cluster: Parquet folders on S3, executors on Kubernetes.
            config = cls(
                project=ProjectConfig(
                    project_name="opensky",
                    # Every table is read and written under this one prefix,
                    # so OPDI_WAREHOUSE runs the whole pipeline elsewhere
                    # without touching the production tables.
                    warehouse_path=os.environ.get(WAREHOUSE_VARIABLE) or OPENSKY_DEFAULT_WAREHOUSE,
                ),
                spark=SparkConfig(
                    app_name="OPDI - OpenSky",
                    driver_memory="10G",
                    # Each executor is a container of heap + overhead = 13.5 GiB
                    # (13,824 MiB) and 2 CPUs. The namespace allows 30 CPUs and
                    # 192 GiB, of which the pod that runs the driver takes 4 CPUs
                    # and 16 GiB: 13 executors fit (26 CPUs, 175.5 GiB). 13
                    # executors instead of 12: step 04 took 1,662 and 1,692 s
                    # instead of 1,760 and 1,763 s (-5%).
                    # The overhead holds everything outside the Java heap: the
                    # Python workers, threads, network buffers. With Spark's
                    # default (10% of the heap, 1.2 GiB) every executor was
                    # killed for memory (exit 137) in step 09 of every full-day
                    # run, and one run failed in step 04b. With 11g of heap and
                    # 2.5 GiB of overhead no executor was killed in two full
                    # runs; the highest use, in step 09, was 13,426 MiB (the
                    # Java process 12,475, the Python workers 951) of 13,824.
                    # 10g of heap and 3.5 GiB of overhead is too little heap: the
                    # one task that writes the day's events file in step 09 then
                    # fails (UNABLE_TO_ACQUIRE_MEMORY). The number and size of
                    # the executors do not change the results.
                    executor_memory="11g",
                    executor_memory_overhead="2560m",
                    executor_cores="2",
                    executor_instances="13",
                    enable_hive=False,
                    enable_iceberg=False,
                    s3_endpoint="https://s3.opensky-network.org",
                    spark_packages="org.apache.spark:spark-hadoop-cloud_2.13:4.1.1",
                    k8s_master="k8s://https://192.168.60.102:6443",
                    k8s_namespace="eurocontrol",
                    # The executor image must carry h3 version 4, which this
                    # package's H3 calls need; tags before -6 carry version 3.
                    k8s_container_image="docker.io/quintengs/opdi-spark:v4.1.1-6",
                    # Not a Spark setting (Spark sets the container memory to
                    # heap + overhead); kept for the record of the pod size.
                    k8s_executor_memory_limit="13824m",
                    # Equal to executor_cores: the namespace quota counts CPU
                    # limits, so a higher limit would reserve CPUs no executor
                    # uses and allow fewer executors.
                    k8s_executor_cores_limit="2",
                    cluster_settings=dict(OPENSKY_CLUSTER_SETTINGS),
                    step_settings={k: dict(v) for k, v in OPENSKY_STEP_SETTINGS.items()},
                    # Step 00a builds the airport zones in Python workers that
                    # hold about 4.4 GiB per executor (measured worldwide). With
                    # the usual 11g of heap the container reached its limit and
                    # executors were killed while the zones were written; 6g of
                    # heap leaves the workers 7.5 GiB in the same container.
                    step_executor_sizes={
                        "00": {"executor_memory": "6g", "executor_memory_overhead": "7680m"}
                    },
                ),
            )
        else:
            raise ValueError(f"Unknown environment: {env}. Use 'local' or 'opensky'.")

        if worldwide:
            config.coverage = CoverageConfig(bbox=None)
            if env != "opensky":
                config.project = replace(
                    config.project,
                    warehouse_path=_worldwide_warehouse(config.project.warehouse_path),
                )
        if warehouse:
            config.project = replace(config.project, warehouse_path=warehouse)
        return config

    def describe_target(self) -> str:
        """Where this configuration reads and writes, as lines to print at start-up.

        Names the warehouse, the release root and the coverage. When the
        ``OPDI_WAREHOUSE`` environment variable is set to another place than
        the warehouse in use, a further line says so, so that a wrong target
        is seen before anything is written.
        """
        lines = [
            f"  warehouse   : {self.project.warehouse_path}",
            f"  release root: {self.project.release_root}",
            f"  coverage    : {self.coverage.label}",
        ]
        variable = os.environ.get(WAREHOUSE_VARIABLE)
        if variable and variable.rstrip("/") != self.project.warehouse_path.rstrip("/"):
            lines.append(
                f"  note        : {WAREHOUSE_VARIABLE} is set to {variable}, but this run "
                f"uses {self.project.warehouse_path}"
            )
        return "\n".join(lines)

    @classmethod
    def default(cls) -> "OPDIConfig":
        """Create the default configuration (``opensky`` environment)."""
        return cls.for_environment("opensky")
