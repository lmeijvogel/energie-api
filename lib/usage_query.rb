# Totals per requested bucket for sources that store usage directly (water, generation).
#
# Group by position: in GROUP BY, "bucket" would mean the view's own hourly
# column rather than the requested bucket.
def query_for_usage_source(ca_view, field)
  <<~QUERY
    SELECT time_bucket($3::interval, bucket, 'Europe/Amsterdam') AS bucket,
      SUM(#{field}) AS usage
    FROM #{ca_view}
    WHERE $1::timestamp <= bucket AND bucket < $2::timestamp
    GROUP BY 1 ORDER BY 1
  QUERY
end
