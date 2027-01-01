"""Reproduce Figure 3 and check Section 4.3 using saved aggregates."""
from pathlib import Path
import hashlib,csv,json,math
import matplotlib as mpl
mpl.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import FixedLocator
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
import sys
from matplotlib import font_manager
font = 'Times New Roman' if any(f.name == 'Times New Roman' for f in font_manager.fontManager.ttflist) else 'DejaVu Serif'
if not __debug__ or len(sys.argv) != 2:
    raise SystemExit("Supply one output directory and enable assertions")
w=Path(sys.argv[1]).resolve()
w.mkdir(parents=True,exist_ok=True)
a=Path(__file__).resolve().parents[2]
audit={'inputs':{}}
def read(file):
    p=a/file
    audit['inputs'][file]=hashlib.sha256(p.read_bytes()).hexdigest()
    return list(csv.DictReader(p.open()))
profile =read('results/pvldb7_edits/profile.csv')
spans=read('results/pvldb8_spans/spans.csv')
assert len(profile)==len(spans)==8
for x in profile:
    y,=[j for j in spans if j['sample']==x['sample']]
    assert x['comparable']==y['comparable'] and x['changed']==y['changed']
    assert int(x['span_le32B'])==int(y['B1'])+int(y['B2_32'])
    assert sum(int(n) for k,n in y.items() if k.startswith('B'))==int(x['changed'])
allpairs,changed,small=[sum(int(x[k]) for x in profile) for k in ['comparable','changed','span_le32B']]
upper=max(100*int(x['span_le32B'])/int(x['comparable']) for x in profile)
assert (allpairs,changed,small)==(3016264,27819,1385)
assert round(100*small/allpairs,3)==0.046 and round(100*changed/allpairs,2)==0.92
assert round(100*(changed-small)/changed,2)==95.02 and round(upper,2)==0.21
audit['difference_profile']={'pairs':allpairs,'changed':changed,'1-32B':small,'longer_32_percent_of_changed':100*(1-small/changed),'max_small_percent':upper}
old=read('results/pvldb7_edits/sweep.csv')
wide=read('results/pvldb8_wide/sweep.csv')
auto=[x for x in old if x['sample']=='v2r0125']
apr=[x for x in old if x['sample']=='v2r0412']
for row in old+wide:
    assert abs(100*int(row['edits'])/int(row['aligned'])-float(row['added_pct']))<1e-8
    assert int(row['n'])==(3 if float(row['target_pct']) else 1)
    assert float(row['min_pct'])<=float(row['median_saving_pct'])<=float(row['max_pct'])
    assert int(row['aligned'])==int(next(i['comparable'] for i in profile if i['sample']==row['sample']))
def get(rows,target,width):
    x,=[x for x in rows if float(x['target_pct'])==target and int(x['width_B'])==width]
    return x
def bracket(rows,width,l,r):
    x,y=get(rows,l,width),get(rows,r,width)
    assert float(x['min_pct'])>0 and float(y['max_pct'])<0
    return [round(float(row['added_pct']),2) for row in [x,y]]
assert bracket(auto,1,4,5)==bracket(auto,32,4,5)==[3.81,4.76]
assert bracket(wide,1,15,16)==[14.29,15.24] and bracket(wide,32,16,17)==[15.24,16.19]
assert float(get(apr,50,1)['min_pct'])<0<float(get(apr,50,1)['max_pct'])
assert float(get(apr,50,32)['min_pct'])>0 and all(float(get(apr,60,d)['max_pct'])<0 for d in (1,32))
assert [round(float(get(apr,t,1)['added_pct']),1) for t in [50,60]]==[42.1,50.5]
audit['plot_rows']={'Jan25_Wide':wide,'Apr12':apr,'Jan25_auto_bracket':[get(auto,t,d) for t in (4,5) for d in (1,32)]}
pair={x['sample']:x for x in read('supplement/data/S2b_ORDER.csv')}
jan=pair['v2r0125'].copy()
for x in read('results/pvldb8_wide/builds.csv'):
    if (x['setting'],x['index'],x['layout'])==('B128','Compact','pair'):
        o={'time':'insertion','sess':'session'}[x['order']]
        for layout in ['request','message']:jan[layout+'_'+o+'_B']=x[layout+'_B']
pair['v2r0125']=jan
ratios={}
for tag,x in pair.items():
    r,m,r2,m2=[int(x[k+'_'+o+'_B']) for o in ['session','insertion'] for k in ['request','message']]
    assert r2>r and m2>m
    ratios[tag]=[r,m,r2,m2,*[round(100*v,1) for v in (1-m/r,1-m2/r2)]]
assert len(ratios)==8 and [k for k,x in ratios.items() if x[-1]<x[-2]]==['v2r0125']
assert ratios['v2r0125'][-2:]==[17.4,15.4] and ratios['ohs21'][-2:]==[35.1,62.1]
assert [round(x/1e6,2) for x in ratios['ohs21'][:4]]==[7.16,4.65,13.38,5.07]
audit['order_session_R_M_insertion_R_M_savings']=ratios
mpl.rcParams.update({'pdf.fonttype':42,'pdf.use14corefonts':False,'axes.unicode_minus':True,'font.size':8.5})
for ko in [False]:
    def s(en,kr):return kr if ko else en
    mpl.rcParams.update({'font.family':font,'font.size':s(8.8,8.15)})
    fig,axes=plt.subplots(1,2,figsize=(252/72,169/72),sharey=True)
    fig.subplots_adjust(left=.142,right=.964,bottom=.207,top=.792,wspace=.13)
    blue='#104C89'
    orange='#BC4518'
    gray='#D1D5D9'
    for col,(ax,rows) in enumerate(zip(axes,[wide,apr])):
        ax.set_title([s('Jan 25 (Wide)','1월 25일 (Wide)'),s('Apr 12','4월 12일')][col],pad=3.2,fontsize=s(9.3,8.8))
        ax.set_xlim(0,math.log(101));ax.set_ylim(-25,45)
        ax.axvspan(0,math.log1p(upper),color=gray,zorder=0)
        for y in [-20,0,20,40]:
            ax.axhline(y,color='#31363b' if y==0 else '#d7dbe1',lw=.65 if y==0 else .4,zorder=.4)
        for width,color,ls,symbol in [(32,orange,'--','s'),(1,blue,'-','o')]:
            data=sorted([x for x in rows if int(x['width_B']) in (0,width)],key=lambda x:float(x['added_pct']))
            coords=[math.log1p(float(x['added_pct'])) for x in data]
            med=[float(x['median_saving_pct']) for x in data]
            lo=[y-float(x['min_pct']) for x,y in zip(data,med)]
            hi=[float(x['max_pct'])-y for x,y in zip(data,med)]
            ax.errorbar(coords,med,yerr=(lo,hi),fmt=symbol,ls=ls,ms=2.65 if width==32 else 2.25,mec=color,mfc='white' if width==32 else color,mew=.55,lw=.88,elinewidth=.6,capsize=.9,color=color,clip_on=False,zorder=2 if width==32 else 3)
        ax.spines[['top','right']].set_visible(False)
        for side in ['left','bottom']:ax.spines[side].set_linewidth(.52)
        ax.set_xticks([math.log1p(v) for v in [0,1,5,20,100]],['0','1','5','20','100'])
        ax.set_yticks([-20,0,20,40])
        ax.tick_params(pad=1.7,length=2.2,width=.55)
    axes[0].set_ylabel(s('Storage saved (%)','저장량 절감률(%)'),labelpad=1.5)
    axes[0].text(2.34,40,s('Ranking reversal','순위 역전 구간'),ha='center',va='center',fontsize=8.2,bbox=dict(facecolor='white',edgecolor='none',pad=.5))
    for width,color,y in [(1,blue,32),(32,orange,24)]:
        lo,hi=bracket(wide,width,15 if width==1 else 16,16 if width==1 else 17)
        axes[0].text(2.34,y,f'{width} B   {lo:.2f}–{hi:.2f}%',ha='center',va='center',color=color,fontsize=8,bbox=dict(facecolor='white',edgecolor='none',pad=.2))
    for target,xytext in [(50,(1.98,-15)),(60,(3.82,29))]:
        x=float(get(apr,target,1)['added_pct'])
        ax=axes[1]
        y=-2.4 if target==50 else 0.7
        ax.annotate(f'{x:.1f}%',xy=(math.log1p(x),y),xytext=xytext,ha='center',va='center',annotation_clip=False,fontsize=8.5,arrowprops=dict(arrowstyle='->',shrinkA=1.0,shrinkB=0.2,color='#252d33',lw=.68))
    fig.text(.55,.025,s('Added edits (% of aligned pairs)','추가 편집률(비교한 메시지 쌍 대비 %)'),ha='center',va='bottom')
    legend=[Line2D([],[],marker='o',color=blue,lw=.85,ms=2.8,label='1 B'),Line2D([],[],marker='s',mfc='white',mec=orange,mew=.6,color=orange,lw=.85,ls='--',ms=3.1,label='32 B'),Patch(color=gray,label=s(f'Observed 1–32 B spans (0–{upper:.2f}%)',f'1–32바이트 차이 관측 범위(0–{upper:.2f}%)'))]
    fig.legend(handles=legend,loc='upper center',bbox_to_anchor=(.52,1.0),ncol=3,frameon=False,borderaxespad=.15,handlelength=1.35,handletextpad=.4,columnspacing=1.3,fontsize=s(8.45,7.75))
    lang=s('en','ko')
    pdf=w/'v8_edits.pdf'
    fig.savefig(pdf,metadata={'CreationDate':None})
    plt.close(fig)
    print(pdf)
