import json
from graphlib import TopologicalSorter
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[1]


def require(condition, message):
    if not condition:
        raise ValueError(message)


# Reject duplicate YAML keys
class StrictLoader(yaml.SafeLoader):

    def construct_mapping(self, node, deep=False):
        seen = set()

        for key_node, _ in node.value:
            key = self.construct_object(key_node)

            require(
                key not in seen,
                f"Duplicate key {key!r} at {key_node.start_mark}"
            )

            seen.add(key)

        return super().construct_mapping(node, deep=deep)


def read_yaml(path):
    with path.open(encoding="utf-8") as stream:
        return yaml.load(stream, Loader=StrictLoader)


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


# Validate Databricks bundle configuration
def check_bundle():

    bundle = read_yaml(ROOT / "databricks.yml")

    included = set()

    for pattern in bundle["include"]:

        matches = list(ROOT.glob(pattern))

        require(matches, f"No files match {pattern}")

        included.update(matches)

    for target in ("dev", "test", "prod"):

        env = ROOT / f"config/{target}/environment.yml"

        require(
            env in included,
            f"{target.upper()} config missing from bundle includes"
        )

        config = read_yaml(env)["targets"][target]

        values = config["variables"]

        require(
            values["environment"] == target,
            f"Expected environment={target}"
        )

        require(
            values["catalog_name"] == f"ecom_{target}",
            f"Expected catalog_name=ecom_{target}"
        )

        for key in (
            "landing_external_location",
            "managed_external_location"
        ):
            require(values.get(key), f"Missing {target} variable: {key}")

        expected_mode = "development" if target == "dev" else "production"

        require(
            config.get("mode") == expected_mode,
            f"{target} must use mode: {expected_mode}"
        )

        for job in (config.get("resources") or {}).get("jobs", {}).values():
            for grant in job.get("permissions", []):
                principal = grant.get("service_principal_name", "")
                if principal.startswith("${var."):
                    name = principal[len("${var."):-1]
                    require(
                        values.get(name),
                        f"{target}: permission uses empty variable {name}"
                    )

        print(f"PASS: {target.upper()} configuration")


    jobs = sorted(
        (ROOT / "resources").glob("*.job.yml")
    )

    require(jobs, "No job files found")

    seen = set()

    for path in jobs:

        require(
            path in included,
            f"Bundle does not include {path.name}"
        )

        for name, job in read_yaml(path)["resources"]["jobs"].items():

            require(
                name not in seen,
                f"Duplicate job: {name}"
            )

            seen.add(name)

            check_job(name, job, path)

    for required in ("setup_schemas_job", "retail_sales_pipeline_job"):
        require(required in seen, f"Missing {required}")


# Validate Databricks job definitions
def check_job(name, job, path):

    graph = {}

    for task in job["tasks"]:

        key = task["task_key"]

        require(
            key not in graph,
            f"Duplicate task: {key}"
        )

        graph[key] = [
            dependency["task_key"]
            for dependency in task.get("depends_on", [])
        ]

        if "notebook_task" in task:

            ref = task["notebook_task"]["notebook_path"]

            file = (path.parent / ref).resolve()

            require(
                file.is_relative_to(ROOT) and file.is_file(),
                f"Missing notebook: {ref}"
            )

            if file.suffix == ".ipynb":

                require(
                    read_json(file).get("cells"),
                    f"Empty notebook: {ref}"
                )

    require(graph, f"No tasks in {name}")

    for key, parents in graph.items():

        missing = set(parents) - graph.keys()

        require(
            not missing,
            f"{key} has unknown dependencies: {missing}"
        )

    # Detect circular task dependencies
    order = list(
        TopologicalSorter(graph).static_order()
    )

    if name == "setup_schemas_job":

        require(
            "setup_schemas" in graph.get("setup_feed_config", []),
            "setup_feed_config must depend on setup_schemas"
        )

    if name == "setup_schemas_job":

        require(
            "setup_schemas" in graph.get("setup_pipeline_tables", []),
            "setup_pipeline_tables must depend on setup_schemas"
        )

    if name == "retail_sales_pipeline_job":

        layers = (
            "bronze_ingest",
            "silver_retail_sales",
            "gold_retail_sales_kpis"
        )

        for upstream, downstream in zip(layers, layers[1:]):
            require(
                upstream in graph.get(downstream, []),
                f"{downstream} must depend on {upstream}"
            )

    print(f"PASS: {name} | valid task order: {order}")


# Validate metadata-driven feed configurations
def check_feeds():

    files = sorted(
        (ROOT / "metadata/feeds").glob("*.json")
    )

    require(files, "No feed definitions found")

    seen = set()

    fields = (
        "feed_id",
        "source_system",
        "source_format",
        "source_path_pattern",
        "ingestion_mode",
        "target_schema",
        "target_table"
    )

    for path in files:

        feed = read_json(path)

        for key in fields:

            value = feed.get(key)

            require(
                isinstance(value, str) and value.strip(),
                f"{path.name}: invalid {key}"
            )

        feed_id = feed["feed_id"].strip().lower()

        require(
            feed_id not in seen,
            f"Duplicate feed_id: {feed_id}"
        )

        seen.add(feed_id)

        version = feed.get("schema_version")

        require(
            type(version) is int and version > 0,
            f"{feed_id}: invalid schema_version"
        )

        require(
            type(feed.get("is_active")) is bool,
            f"{feed_id}: is_active must be boolean"
        )

        options = feed.get("read_options")

        require(
            isinstance(options, dict)
            and all(
                isinstance(value, str)
                for value in options.values()
            ),
            f"{feed_id}: read_options must map strings to strings"
        )

        print(f"PASS: feed {feed_id}")


if __name__ == "__main__":

    check_bundle()

    check_feeds()

    print("Configuration checks passed")