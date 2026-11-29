# Runs the query against the local dev database (see dev/README.md), on a temporary table.
require "minitest/autorun"
require "pg"
require "usage_query"

class UsageQueryTest < Minitest::Test
  def setup
    @db = PG.connect(host: "127.0.0.1", port: ENV.fetch("DB_PORT", "5432"), user: "postgres",
                     password: "local", dbname: "measurements")
    @db.exec("SET timezone = 'Europe/Amsterdam'")
    @db.exec("CREATE TEMP TABLE hourly (bucket timestamptz, usage_dl integer)")
    @db.exec(<<~SQL)
      INSERT INTO hourly VALUES
        ('2025-06-01 08:00', 10), ('2025-06-01 19:00', 20),
        ('2025-06-02 07:00', 5), ('2025-06-02 08:00', 5), ('2025-06-02 23:00', 5)
    SQL
  end

  def teardown
    @db&.close
  end

  def run_query(bucket_size)
    @db.exec(query_for_usage_source("hourly", "usage_dl"), ["2025-06-01", "2025-07-01", bucket_size])
       .map { |row| [row["bucket"], row["usage"].to_i] }
  end

  def test_returns_one_total_per_day
    assert_equal [["2025-06-01 00:00:00+02", 30], ["2025-06-02 00:00:00+02", 15]], run_query("1 day")
  end

  def test_returns_one_total_per_month
    assert_equal [["2025-06-01 00:00:00+02", 45]], run_query("1 month")
  end
end
