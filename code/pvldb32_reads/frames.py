"""Read only ClickHouse frame headers of the merged B16 parts in this workspace."""
import struct, csv
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
P=ROOT/'processed/pvldb32_reads'
O=ROOT/'results/pvldb32_reads'
def frames(p):
    with p.open('rb') as f:
        size=p.stat().st_size
        while f.tell()<size:
            codec, compressed, original=struct.unpack('<16xBII',f.read(25))
            assert compressed>=9 and codec in (2,130,144,145,146,147,148,149,150,151,152,153,154,155,156,157)
            f.seek(compressed-9,1)
            yield original
        assert f.tell()==size
def main():
    result=[]
    for r in csv.DictReader((O/'parts.csv').open()):
        n=r['target_GB']
        table=r['table']
        root=P/n/'server/data/data'/('scaletyp16' if table=='arr_typ' else 'scalemsg16')/table
        parts=[p for p in root.glob('all_*') if p.name.split('_')[-1]!='0']
        target,=[p for p in parts if int((p/'count.txt').read_text())==int(r['rows'])]
        assert target.resolve().is_relative_to(P/n)
        files=list(target.glob('*.bin'))
        sizes=[b for f in files for b in frames(f)]
        assert sum(sizes)==int(r['uncompressed_B'])
        result.append(dict(GB=n,table=table,kind='Compact' if (target/'data.bin').exists() else 'Wide',
            data_files=len(files),frames=len(sizes),uncompressed_B=sum(sizes),largest_frame_B=max(sizes)))
    with (O/'frames.csv').open('x',newline='') as fo:
        w=csv.DictWriter(fo,result[0],lineterminator='\n')
        w.writeheader()
        w.writerows(result)
if __name__=='__main__':main()
