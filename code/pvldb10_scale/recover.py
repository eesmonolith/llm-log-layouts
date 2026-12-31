"""Export the profile of the incomplete three-layout series. Does not measure new calls."""
from build import P,O,R,B
from pathlib import Path
out=O/'continuation'
assert not (out/'complete.json').exists() and not (out/'profile.csv').exists()
obs=B.rows(out/'host.csv')
assert len(obs)==28 and len(B.rows(out/'calls.csv'))==4*153+92
assert (int(obs[-1]['swapouts'])-int(obs[12]['swapouts']))*B.read(out/'design.json')['pagesize']>=256*1024**2
with B.server(19886,P/'recovery_slot',5*1024**3) as ctrl:
    ctrl.command('SYSTEM FLUSH LOGS')
    diag=ctrl.query("""SELECT log_comment,query_duration_ms,read_rows,read_bytes,ProfileEvents['CompressedReadBufferBytes'],
        memory_usage,result_rows,length(thread_ids) FROM system.query_log WHERE type='QueryFinish' AND (startsWith(log_comment,'pair10b_') OR startsWith(log_comment,'pair10c_'))
        ORDER BY query_start_time_microseconds""").result_rows
    for row in diag:R.record(out/'profile.csv',dict(zip('tag ms read_rows read_B decompressed_B peak_alloc_B rows threads'.split(),row)))
B.save(out/'partial.json',{p.name:B.sha(p) for p in out.iterdir() if p.is_file()})
print(len(diag),'server observations on 11 complete rounds and the partial twelfth, including warm-ups')
