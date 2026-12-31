"""Server-side Q1: reassemble canonical request bytes from the message table inside ClickHouse (no Python reassembly).
Canonical bytes = json.dumps([...message dicts...], ensure_ascii=False, separators=(',',':')) with message key order
role, content, [tool_name if not null], tokens, ts, user (extra is empty in logs A/B; asserted by the full-table check)."""
JSETTINGS = {"output_format_json_escape_forward_slashes": 0, "output_format_json_quote_64bit_integers": 0,
             "output_format_json_quote_64bit_floats": 0, "output_format_json_named_tuples_as_objects": 1}
def _pairs():
    """(raw char, JSON escape) exactly as Python json.dumps(ensure_ascii=False): backslash, quote, \\n \\r \\t \\b \\f, other C0 controls as lowercase \\u00xx.
    U+007F, U+2028, U+2029 and non-ASCII stay raw. (ClickHouse's own JSON writer differs: uppercase \\u001B, escapes U+2028/2029.)"""
    esc = {0x5c: b"\\\\", 0x22: b'\\"', 10: b"\\n", 13: b"\\r", 9: b"\\t", 8: b"\\b", 12: b"\\f"}
    for c in range(32):
        esc.setdefault(c, ("\\u%04x" % c).encode())
    order = [0x5c] + [k for k in esc if k != 0x5c]
    return ", ".join(f"(unhex('{k:02X}'), unhex('{esc[k].hex().upper()}'))" for k in order)
PAIRS = _pairs()
def J(x):
    return (f"if(isNull({x}), 'null', concat('\"', arrayFold((acc, pr) -> replaceAll(acc, pr.1, pr.2), [{PAIRS}], CAST(assumeNotNull({x}) AS String)), '\"'))")
# python repr(float): shortest round-trip digits, always with fractional part for non-integral values; ts values are non-integral (checked)
def MSG(db):
    return (f"concat('{{\"role\":', {J('role')}, ',\"content\":', {J('content')}, "
            f"if(isNull(tool_name), '', concat(',\"tool_name\":', {J('tool_name')})), "
            f"',\"tokens\":', toString(tokens), ',\"ts\":', toString(ts), ',\"user\":', {J('usr')}, '}}')")
# V1: per-request map lookup, ordered by the stored ordinal array (multiplicity preserved).
def q1_map(db):
    return (f"WITH (SELECT ords FROM {db}.arr_req WHERE sid = {{s:String}} AND turn = {{t:Int32}}) AS o "
            f"SELECT concat('[', arrayStringConcat(arrayMap(x -> m[x], o), ','), ']') FROM ("
            f"SELECT mapFromArrays(groupArray(ord), groupArray(j)) AS m FROM ("
            f"SELECT ord, {MSG(db)} AS j FROM {db}.arr_msg WHERE sid = {{s:String}} AND has(o, ord)))")
# V2: JOIN on (sid, ord) with request position, groupArray ordered by position.
def q1_join(db):
    return (f"SELECT concat('[', arrayStringConcat(arrayMap(p -> p.2, arraySort(x -> x.1, groupArray((pos, j)))), ','), ']') FROM ("
            f"SELECT r.pos AS pos, m.j AS j FROM ("
            f"SELECT arrayJoin(arrayEnumerate(ords)) AS pos, ords[pos] AS ord FROM {db}.arr_req WHERE sid = {{s:String}} AND turn = {{t:Int32}}) AS r "
            f"INNER JOIN (SELECT ord, {MSG(db)} AS j FROM {db}.arr_msg WHERE sid = {{s:String}}) AS m ON r.ord = m.ord)")
Q1 = {"map": q1_map, "join": q1_join}
