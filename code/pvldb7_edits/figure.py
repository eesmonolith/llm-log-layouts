"""Create both copies of the edit-rate plot with TeX Live and Linux Libertine."""
from pathlib import Path
import argparse,math,csv,tempfile,subprocess
ROOT=Path(__file__).resolve().parents[2]
HEADER=r"""\pdfminorversion=5
\pdfinfoomitdate=1
\pdftrailerid{}
\pdfsuppressptexinfo=-1
\documentclass[tikz,border=0pt]{standalone}
\usepackage[T1]{fontenc}
\usepackage{libertine}
\definecolor{rust}{HTML}{B14015}
\definecolor{blue}{HTML}{15629C}
\definecolor{natural}{HTML}{ADD9BF}
\begin{document}
\fontsize{9.5}{10.8}\selectfont
\begin{tikzpicture}[x=1bp,y=1bp,every node/.style={inner sep=0bp,outer sep=0bp}]
\path[use as bounding box] (0,0) rectangle (252,155);
"""
def make(path,rows,upper):
    lines=[HEADER]
    def put(cmd):lines.append('\\'+cmd+';')
    def label(x,y,s,opt=''):put(f'node[{opt}] at ({x},{y}) {{'+s+'}')
    def marker(x,y,width):
        if width==1:put(f'fill[blue] ({x},{y}) circle[radius=1.65bp]')
        else:put(f'draw[rust,fill=white,line width=.9bp] ({x-1.45},{y-1.45}) rectangle ({x+1.45},{y+1.45})')
    for u,x in [(1,16),(32,62)]:
        style='blue' if u==1 else 'rust,dashed'
        put(f'draw[{style},line width=1bp] ({x-7},147) -- ({x+7},147)')
        marker(x,147,u);label(x+10,147,f'{u} B','anchor=west')
    put('fill[natural] (101,143) rectangle (111,151)')
    label(115,147,r'Observed range (0--0.21\%)','anchor=west')
    label(7,77,r'Storage saved (\%)','rotate=90')
    label(141,6,r'Added edits (\% of aligned pairs)')
    for l,tag,title in [(33,'v2r0125','Jan 25'),(146,'v2r0412','Apr 12')]:
        def X(v):return l+97*math.log1p(v)/math.log(101)
        def Y(v):return 29+94*(v+25)/70
        label(l+48.5,132,title)
        put(f'fill[natural] ({l},29) rectangle ({X(upper)},123)')
        for v in [-20,0,20,40]:
            ink='black!85,line width=.65bp' if v==0 else 'black!20,line width=.42bp'
            put(f'draw[{ink}] ({l},{Y(v)}) -- ({l+97},{Y(v)})')
            if l==33:label(l-4,Y(v),f'${v}$','anchor=east')
        put(f'draw[black!65,line width=.5bp] ({l},123) -- ({l},29) -- ({l+97},29)')
        for v in (0,1,5,20,100):
            put(f'draw[black!65] ({X(v)},29) -- ({X(v)},26.5)')
            label(X(v),20,str(v))
        for width in [32,1]:
            pts=[(X(float(r['added_pct'])),Y(float(r['median_saving_pct']))) for r in rows
                if r['sample']==tag and int(r['width_B']) in (0,width)]
            style='blue' if width==1 else 'rust,dash pattern=on 2.8bp off 1.65bp'
            put(f'draw[{style},line join=round,line width=1bp] '+' -- '.join(f'({x},{y})' for x,y in pts))
            for x,y in pts:marker(x,y,width)
    tex='\n'.join(lines)+r'\end{tikzpicture}\end{document}'+'\n'
    with tempfile.TemporaryDirectory() as tmp:
        p=Path(tmp)
        (p/'edit.tex').write_text(tex)
        subprocess.run(['pdflatex','-interaction=nonstopmode','-halt-on-error','edit.tex'],cwd=p,check=True,stdout=subprocess.DEVNULL)
        path.parent.mkdir(exist_ok=True,parents=True)
        path.write_bytes((p/'edit.pdf').read_bytes())
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('output',type=Path)
    p.add_argument('--base',type=Path,default=ROOT/'results/pvldb7_edits')
    args=p.parse_args()
    upper=max(float(r['span_le32B_percent']) for r in csv.DictReader((args.base/'profile.csv').open()))
    make(args.output,list(csv.DictReader((args.base/'sweep.csv').open())),upper)
