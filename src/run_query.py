import sys, json
from pyspark.sql import SparkSession
from sql_script import execute_script
import config as CFG

def main():
    sql_path = sys.argv[1]
    limit = int(sys.argv[2]) if len(sys.argv) > 2 else CFG.MAX_ROWS
    with open(sql_path, encoding='utf-8') as f:
        sql = f.read().strip()
    spark = SparkSession.builder.appName(CFG.APP_NAME_YARN).getOrCreate()
    try:
        print(json.dumps(execute_script(spark, sql, limit), ensure_ascii=False))
    except Exception as e:
        print(json.dumps({"error": str(e)}, ensure_ascii=False))
    finally:
        spark.stop()

if __name__ == '__main__':
    main()
