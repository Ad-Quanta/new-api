import unittest

from sync import (
    identifier,
    postgres_type,
    sharded_source_queries,
    source_query,
    source_expression,
    table_statements,
    target_name,
)


def column(
    name: str,
    data_type: str,
    *,
    nullable: bool = False,
    udt_name: str = "",
    precision: int | None = None,
    scale: int | None = None,
) -> dict[str, object]:
    return {
        "name": name,
        "data_type": data_type,
        "udt_name": udt_name,
        "nullable": nullable,
        "numeric_precision": precision,
        "numeric_scale": scale,
        "datetime_precision": 6,
    }


class PgOdsSyncTest(unittest.TestCase):
    def test_identifier_rejects_sql_syntax(self) -> None:
        self.assertEqual(identifier("user_events"), "user_events")
        with self.assertRaisesRegex(ValueError, "Invalid SQL identifier"):
            identifier("users; DROP TABLE ods.users")

    def test_common_postgres_types_map_to_clickhouse(self) -> None:
        self.assertEqual(postgres_type(column("id", "bigint")), "Int64")
        self.assertEqual(
            postgres_type(column("amount", "numeric", precision=18, scale=2)),
            "Decimal(18, 2)",
        )
        self.assertEqual(postgres_type(column("amount", "numeric")), "String")
        self.assertEqual(
            postgres_type(column("note", "text", nullable=True)),
            "Nullable(String)",
        )

    def test_json_and_binary_are_read_as_strings(self) -> None:
        self.assertEqual(
            source_expression(column("payload", "jsonb")),
            'CAST("payload" AS text) AS "payload"',
        )
        self.assertEqual(
            source_expression(column("blob", "bytea")),
            'encode("blob", \'hex\') AS "blob"',
        )

    def test_target_uses_atomic_staging_tables(self) -> None:
        statements = table_statements(
            "ods",
            "new_api_users",
            "warehouse",
            [column("id", "bigint"), column("updated_at", "timestamp with time zone")],
            ["id"],
        )
        self.assertEqual(len(statements), 4)
        self.assertIn("ods`.`new_api_users_local", statements[0])
        self.assertIn("ON CLUSTER warehouse", statements[0])
        self.assertIn("ENGINE = MergeTree", statements[0])
        self.assertIn("ENGINE = Distributed(", statements[1])
        self.assertIn("cityHash64(tuple(`id`))", statements[1])
        self.assertIn("new_api_users_stage_local", statements[2])
        self.assertIn("new_api_users_stage", statements[3])

    def test_source_query_is_read_only_and_quotes_identifiers(self) -> None:
        query = source_query(
            "public",
            "channels",
            [column("id", "bigint"), column("balance", "numeric")],
        )
        self.assertEqual(
            query,
            'SELECT "id", CAST("balance" AS text) AS "balance" '
            'FROM "public"."channels"',
        )

    def test_target_name_uses_source_prefix(self) -> None:
        self.assertEqual(target_name("new_api", "logs"), "new_api_logs")

    def test_source_queries_partition_composite_primary_key(self) -> None:
        queries = sharded_source_queries(
            'SELECT * FROM "public"."abilities"',
            ["group", "model", "channel_id"],
            4,
        )
        self.assertEqual(len(queries), 4)
        self.assertIn('CAST("group" AS TEXT)', queries[0])
        self.assertIn('CAST("channel_id" AS TEXT)', queries[0])
        self.assertIn("MOD((hashtext(CONCAT_WS(CHR(31)", queries[0])
        self.assertTrue(queries[3].endswith("= 3"))


if __name__ == "__main__":
    unittest.main()
