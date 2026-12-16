/**
 * Global configuration and helper utilities for GCS to BigQuery Dataform ingestion.
 */
const BUCKET_NAME = "la28-demo2";
const BQ_LOCATION = "US";

/**
 * Generates the Cloud Storage URI for a given folder and parquet file, or a wildcard for the folder.
 */
function getGcsParquetUri(folder, file) {
  return `gs://${BUCKET_NAME}/${folder}/${file}.parquet`;
}

function getFolderParquetWildcardUri(folder) {
  return `gs://${BUCKET_NAME}/${folder}/*.parquet`;
}

/**
 * Returns DDL statement to ensure the destination BigQuery dataset/schema exists.
 */
function ensureDatasetDdl(ctx, folder) {
  return `CREATE SCHEMA IF NOT EXISTS \`${ctx.database()}.${folder}\` OPTIONS (location = '${BQ_LOCATION}');`;
}

module.exports = {
  BUCKET_NAME,
  BQ_LOCATION,
  getGcsParquetUri,
  getFolderParquetWildcardUri,
  ensureDatasetDdl,
};
