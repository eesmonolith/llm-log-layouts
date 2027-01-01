"""Generate the paired conceptual example and measured OH comparison from S10."""
import csv,json
from pathlib import Path
import matplotlib as mpl
mpl.use('Agg')
from matplotlib import pyplot as plt
from matplotlib.patches import Rectangle
mpl.rcParams.update({'pdf.fonttype':42,'pdf.use14corefonts':False})
import sys
from matplotlib import font_manager
font = 'Times New Roman' if any(f.name == 'Times New Roman' for f in font_manager.fontManager.ttflist) else 'DejaVu Serif'
if not __debug__ or len(sys.argv) != 2:
    raise SystemExit("Supply one output directory and enable assertions")
w=Path(sys.argv[1]).resolve()
w.mkdir(parents=True,exist_ok=True)
a=Path(__file__).resolve().parents[2]
p=a/'supplement/data/S10_SYMMETRIC.csv'
r,=[x for x in csv.DictReader(p.open()) if x['sample']=='ohs21' and x['level']=='3']
def v(key):return int(r[key+'_B'])
amounts=[(v('request'),v('message')+v('request_index')),(v('request')-v('R_frame'),v('message')-v('D_frame')+v('request_index')-v('I_frame')),(v('wide_request'),v('wide_message')+v('wide_request_index'))]
totals=[x-y for x,y in amounts]
assert totals==[v('net'),v('net')-v('frame'),v('wide_net')]
assert [round(z/1e6,2) for z in totals]==[2.51,1.70,1.41]
assert v('message')==v('wide_message') and v('D_window')==v('D_frame')==0
assert round(v('wide_request_index')/1e6,3)==.075
assert round(100*(v('repeat_seq')+v('other_sequence'))/(v('repeats')+v('other')),1)==84.1
(w/'scope.json').write_text(json.dumps(dict(sample='ohs21',level=3,request_and_message_with_index_B=amounts,net_B=totals,components=r),indent=2))
for ko in [False]:
 def s(en,kr):return kr if ko else en
 fig=plt.figure(figsize=(505/72,157/72))
 ax=fig.add_axes([0,0,1,1],xlim=(0,505),ylim=(157,0))
 ax.axis('off')
 ink='#162a3f'; blue='#17528b'; light='#dfebf7'; sand='#faebd7'; ochre='#8b460a'
 def text(x,y,t,sz=9,ha='left',bold=False,c=ink):
  return ax.text(x,y,t,ha=ha,va='center',fontsize=sz-(.55 if ko else 0),fontfamily=font,weight='bold' if bold else 'normal',color=c)
 def box(x,y,width,t,fc,edge):
  ax.add_patch(Rectangle((x,y-8),width,16,facecolor=fc,edgecolor=edge,linewidth=.65))
  text(x+width/2,y,t,9,'center',False,edge)
 def line(x,y,x2,y2,c='#b6bfc7',ls='-'):ax.plot([x,x2],[y,y2],lw=.65,color=c,ls=ls)
 text(1,8,s('(a)  What repeats in the second request?','(a)  두 번째 요청에는 무엇이 반복되는가?'),10,bold=True)
 text(260,8,s('(b)  Storage on OpenHands (MB)','(b)  OpenHands 표본의 저장량(MB)'),10,bold=True)
 line(248,1,248,155)
 for i,label in enumerate([s('Earlier text out of reach','이전 내용이 압축 범위 밖에 있을 때'),s('Earlier text matched','압축기가 이전 내용을 찾았을 때'),s('Messages referenced by number','메시지를 번호로 참조할 때')]):
  y=27+46*i
  text(2,y,label,9.1,bold=True)
  y+=18
  if i==0:
   box(2,y,63,s('Prompt','개발자 지시'),light,blue);box(69,y,64,s('Error','오류'),light,blue)
  elif i==1:box(2,y,131,s('Copy by distance and length','거리와 길이로 복사'),sand,ochre)
  else:box(2,y,131,s('Request index   [1, 2, 3]','요청 인덱스  [1, 2, 3]'),'#eef2f4',ink)
  box(139,y,96,s('Rerun output','재실행 출력')+('' if i<2 else s('  (3)','  (3번)')),'white',ink)
 for x,c,label in [(260,blue,s('JSON requests','JSON 요청')),(356,'#b15714',s('Messages with index','메시지와 요청 인덱스'))]:
  ax.add_patch(Rectangle((x,22),10,7,facecolor=c))
  text(x+14,25.5,label)
 for j,((req,msg),desc) in enumerate(zip(amounts,[s('B128','B128'),s('Joined frames','프레임 병합'),s('Joined frames','프레임 병합')])):
  y=48+40*j
  text(260,y,desc,9,bold=True)
  text(260,y+12,s('128 MiB window','윈도 128 MiB') if j<2 else s('512 MiB window','윈도 512 MiB'),8.6)
  for off,byt,col in [(0,req,blue),(12,msg,'#b15714')]:
   length=byt/1e6*18.45
   ax.add_patch(Rectangle((334,y+off-4.6),length,9.2,facecolor=col))
   text(338+length,y+off,f'{byt/1e6:.2f}',8.9)
  if j<2:line(260,y+26,502,y+26)
 fig.savefig(w/'copy_cost.pdf',metadata={'CreationDate':None})
 print(w/'copy_cost.pdf')
 plt.close(fig)
