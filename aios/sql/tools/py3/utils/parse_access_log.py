#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import argparse
import sys
import json
from urllib.parse import unquote

DEFAULT_PARAM_VALUE = 'Other'


def parse_dynamic_params(kvpair):
    if 'urlencode_data:true' in kvpair:
        left = kvpair.find('dynamic_params:') + len('dynamic_params:')
        right = kvpair.find(';', left)
        value = unquote(kvpair[left:right])
    else:
        left = kvpair.find('dynamic_params:[[') + len('dynamic_params:')
        right = kvpair.find(']];', left) + len(']]')
        value = kvpair[left:right]
        value = value.replace('\\\\', '\\')  # ref aone #48012004
    return json.loads(value)


def parse_param_from_log(record, pattern):
    left = record.find('query=[') + len('query=[')
    right = record.find('run_info=')
    query = record[left:right].strip()[:-1]
    sql, kvpair = query.split('&&kvpair=')
    dynamic_params = parse_dynamic_params(kvpair)
    end = sql.rfind(pattern)
    if end == -1:
        return DEFAULT_PARAM_VALUE
    return dynamic_params[0][sql[:end].count('?')]


def main():
    parser = argparse.ArgumentParser(description='''cat sql_access.log | ./%(prog)s 'contain(seller_id,' ''')
    parser.add_argument('pattern')
    args = parser.parse_args()
    for line in sys.stdin:
        try:
            param = parse_param_from_log(line, args.pattern)
        except BaseException:
            param = DEFAULT_PARAM_VALUE
        sys.stdout.write(str(param))
        sys.stdout.write('\t')
        sys.stdout.write(line)


def run_case():
    record = '''query=[query=select * from sample where a=? and b=? and contain(item_id, ?) and c=? and d=? and e=? &&kvpair=dynamic_params:[["a","b","sample-01",4,5,6]];] run_info={}'''
    assert parse_param_from_log(record, 'contain(item_id, ?)') == 'sample-01'
    assert parse_param_from_log(record, 'item_id,') == 'sample-01'

    record = r'''query=[query=select count(*) from sample where a=? and b=? and c=? and d=? and e=? and contain(item_id, ?) and f=? and g=? and h=? and i=? &&kvpair=dynamic_params:[["one|two","x",3,4,"a|b","sample-02","a\\"b",8,9,10]];] run_info={}'''
    assert parse_param_from_log(record, 'contain(item_id, ?)') == 'sample-02'
    assert parse_param_from_log(record, 'f=?') == 'a"b'
    assert parse_param_from_log(record, 'missing') == DEFAULT_PARAM_VALUE

    kvpair = 'urlencode_data:true;dynamic_params:%5B%5B42%2C%22a%7Cb%22%2C%22x%3By%22%2C18014398509481984%5D%5D;'
    assert parse_dynamic_params(kvpair) == [[42, 'a|b', 'x;y', 18014398509481984]]


if __name__ == '__main__':
    run_case()
    main()
