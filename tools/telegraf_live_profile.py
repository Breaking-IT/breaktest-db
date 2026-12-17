"""Generate the dataset profile for Telegraf's host and Docker inputs."""

import argparse
import json

DOCKER = "container_name container_image container_status container_version engine_host git_commit server_version maintainer container_id"
tables = {}
rollups = {}


def table(name, keys, metrics, tags="", floats="", counters="", signed=""):
    fields = [["time", "timestamp_us", False], ["host", "text", True]]
    for kind, names in [
        ("text", tags),
        ("float64", floats),
        ("uint64", counters),
        ("int64", signed),
    ]:
        fields.extend([field, kind, True] for field in names.split())
    fields.append(["influx_extra", "json", True])
    tables[name] = fields
    rollups[name] = dict(
        dimensions=["host", *keys.split()],
        fields=metrics.split(),
        intervals=[60000000, 300000000],
    )


table(
    "cpu",
    "cpu",
    "usage_idle",
    "cpu",
    "usage_guest usage_guest_nice usage_idle usage_iowait usage_irq usage_nice usage_softirq usage_steal usage_system usage_user",
)
table(
    "mem",
    "",
    "available_percent",
    floats="available_percent used_percent",
    counters="active available buffered cached commit_limit committed_as dirty free high_free high_total huge_page_size huge_pages_free huge_pages_total inactive low_free low_total mapped page_tables shared slab sreclaimable sunreclaim swap_cached swap_free swap_total total used vmalloc_chunk vmalloc_total vmalloc_used write_back write_back_tmp",
)
table(
    "net",
    "interface",
    "bytes_recv bytes_sent",
    "interface",
    counters="bytes_recv bytes_sent drop_in drop_out err_in err_out packets_recv packets_sent",
    signed="speed",
)
table(
    "disk",
    "path",
    "free used_percent",
    "device fstype mode path",
    "inodes_used_percent used_percent",
    "free inodes_free inodes_total inodes_used total used",
)
table(
    "diskio",
    "name",
    "reads writes",
    "name",
    counters="io_time iops_in_progress merged_reads merged_writes read_bytes read_time reads weighted_io_time write_bytes write_time writes",
)
table(
    "ping",
    "name",
    "average_response_ms percent_packet_loss",
    "name url",
    "average_response_ms maximum_response_ms minimum_response_ms percent_packet_loss standard_deviation_ms",
    signed="packets_received packets_transmitted result_code ttl",
)
table(
    "docker_container_cpu",
    "container_name",
    "usage_percent",
    DOCKER + " cpu",
    "usage_percent",
    "throttling_periods throttling_throttled_periods throttling_throttled_time usage_in_kernelmode usage_in_usermode usage_system usage_total",
)
table(
    "docker_container_mem",
    "container_name",
    "usage",
    DOCKER,
    "usage_percent",
    "active_anon active_file inactive_anon inactive_file limit max_usage pgfault pgmajfault unevictable usage",
)
table(
    "docker_container_net",
    "container_name network",
    "rx_bytes tx_bytes",
    DOCKER + " network",
    counters="rx_bytes rx_dropped rx_errors rx_packets tx_bytes tx_dropped tx_errors tx_packets",
)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--durable-writes",
        action="store_true",
        help="Sync each batch to the WAL before acknowledging it",
    )
    args = parser.parse_args()
    print(
        json.dumps(
            dict(
                version=1,
                lifecycle="continuous",
                tables=tables,
                grouped_rollups=rollups,
                settings=dict(
                    durable_writes=args.durable_writes,
                    flush_ms=300000,
                    flush_rows=50000,
                    flush_bytes=33554432,
                    partition="month",
                ),
            )
        )
    )
