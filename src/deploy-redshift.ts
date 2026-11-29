import { deployRedshiftPipeline, readRedshiftConfig } from "./redshift-pipeline.js";

await deployRedshiftPipeline(readRedshiftConfig());
