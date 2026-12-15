
import re
import time

from config import ALLOWED_STATEMENTS

def split_sql(text):
    parts, buf = [], []
    quote = None
    depth = 0
    line = False
    i = 0
    def flush():
        value = ''.join(buf).strip()
        if re.sub(r'/\*.*?\*/', '', value, flags=re.S).strip():
            parts.append(value)
        buf[:] = []
    while i < len(text):
        c = text[i]
        n = text[i:i+2]
        if line:
            if c == '\n':
                line = False
                buf.append('\n')
            i += 1
            continue
        if depth:
            buf.append(c)
            if n == '/*':
                depth += 1
                buf.append('*')
                i += 2
            elif n == '*/':
                depth -= 1
                buf.append('/')
                i += 2
            else:
                i += 1
            continue
        if quote:
            buf.append(c)
            if c == '\\' and quote != '`' and i+1 < len(text):
                buf.append(text[i+1])
                i += 2
                continue
            if c == quote:
                if i+1 < len(text) and text[i+1] == quote:
                    buf.append(text[i+1])
                    i += 2
                    continue
                quote = None
            i += 1
            continue
        if n == '--':
            line = True
            buf.append(' ')
            i += 2
        elif n == '/*':
            depth = 1
            buf.append(n)
            i += 2
        elif c in ("'", '"', '`'):
            quote = c
            buf.append(c)
            i += 1
        elif c == ';':
            flush()
            i += 1
        else:
            buf.append(c)
            i += 1
    if quote or depth:
        raise ValueError('字符串、标识符或块注释未闭合')
    flush()
    return parts

def validate_script(sql):
    statements = split_sql(sql)
    if not statements:
        raise ValueError('SQL 不能为空（仅注释）')
    allowed = set(ALLOWED_STATEMENTS)
    for i, stmt in enumerate(statements, 1):
        clean = re.sub(r'/\*.*?\*/', ' ', stmt, flags=re.S).strip()
        first = clean.split(None, 1)[0].lower()
        if first not in allowed:
            raise ValueError('第 %d 条语句不支持：%s' % (i, first))
    return statements

def execute_script(spark, sql, limit):
    statements = validate_script(sql)
    result = {'columns': [], 'rows': [], 'truncated': False}
    details = []
    for i, statement in enumerate(statements, 1):
        started = time.time()
        try:
            df = spark.sql(statement)
            rows = df.limit(limit + 1).toJSON().collect()
            columns = list(df.columns)
            if columns:
                result.update(columns=columns, rows=rows[:limit], truncated=len(rows)>limit)
            details.append({'index': i, 'success': True, 'elapsed_ms': int((time.time()-started)*1000)})
        except Exception as e:
            result.update(error='第 %d/%d 条 SQL 执行失败，后续已停止：%s' % (i,len(statements),e),
                          failed_statement=i, failed_sql=statement)
            break
    result.update(statements=details, statement_count=len(statements), completed_count=len(details))
    return result
