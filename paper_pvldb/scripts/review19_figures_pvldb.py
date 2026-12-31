#!/usr/bin/env python3
"""Render three review19 figures from saved, fingerprinted aggregate results.
PVLDB copy of paper/scripts/review19_figures.py (2026-12-05): the W2 legend reads "LDM on" because the e7 W2 cells use
explicit ZSTD(3, 21) (results/eab/rev10/e7/e7_cells_slot1.csv), whose two-argument ClickHouse codec enables LDM."""
from pathlib import Path
import argparse,csv,hashlib,json,math
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager
from matplotlib.ticker import FixedLocator,NullLocator

ROOT=Path(__file__).resolve().parents[2]
RED='#b2182b';BLUE='#2166ac'
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def main():
 ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--out',type=Path,default=ROOT/'paper_pvldb/figures');args=ap.parse_args();out=args.out.resolve();out.mkdir(parents=True,exist_ok=True)
 datafile=ROOT/'paper/tables/r19_sources.json';data=json.loads(datafile.read_text());sources={'paper/tables/r19_sources.json':sha(datafile)}
 for n,h in data['source_sha256'].items():assert sha(ROOT/n)==h,n
 times=font_manager.findfont(font_manager.FontProperties(family='Times New Roman'),fallback_to_default=False)
 plt.rcParams.update({'font.family':'serif','font.serif':['Times New Roman','Times'],'mathtext.fontset':'stix','font.size':8.5,'axes.labelsize':8.5,'legend.fontsize':8.5,'xtick.labelsize':8.5,'ytick.labelsize':8.5,'axes.titlesize':8.5,'pdf.fonttype':42,'axes.linewidth':.6})
 def save(fig,stem):
  fig.savefig(out/(stem+'.pdf'),metadata={'Creator':'review19_figures.py','CreationDate':None,'ModDate':None});fig.savefig(out/(stem+'.png'),dpi=180);plt.close(fig)
 def read(n):
  p=ROOT/n;sources[n]=sha(p)
  with p.open(newline='')as stream:return list(csv.DictReader(stream))
 # First-page champion: numeric points unchanged, query roles and sweep marks added.
 tags=['v2d0224','v2d0128','v2d0503','v2d0423','v2r0125','v2r0412','v2r0421','ohs21']
 labels=['Feb 24*','Jan 28','May 3','Apr 23*','Jan 25*','Apr 12','B (Apr 21)*','A (OH)*','All']
 old=json.loads((ROOT/'paper/figures/fig_f17_normalization_points.json').read_text())['points'];points=[]
 rows=read('results/eab/rev9/i1_tuned/headline_table.csv')
 for tag in tags:
  q={r['view']:r for r in rows if r['tag']==tag and r['order']=='real'};assert set(q)=={'req','msg'}
  points.append({'sample':tag,'default':float(q['req']['chsess_default'])/float(q['msg']['chsess_default']),'B128':float(q['req']['chsess_tuned_z327'])/float(q['msg']['chsess_tuned_z327'])})
 d={r['view']:float(r['bytes_real_order'])for r in read('results/eab/linux/v2_all/inflation.csv')if r['layout']=='CH session key, final'};t={r['view']:float(r['final_bytes'])for r in read('results/eab/rev10/e1b/e1_summary_slot0.csv')if r['key']=='sess'}
 points.append({'sample':'v2all','default':d['req']/d['msg'],'B128':t['req']/t['msg']})
 for a,b in zip(points,old):assert a['sample']==b['sample']and math.isclose(a['default'],b['default'],abs_tol=1e-12,rel_tol=0)and math.isclose(a['B128'],b['tuned'],abs_tol=1e-12,rel_tol=0)
 fig,ax=plt.subplots(figsize=(3.5,2.68));x=list(range(9));v=[p['default']for p in points];w=[p['B128']for p in points]
 ax.vlines(x,w,v,color='0.65',linewidth=.8);ax.plot(x,v,'o',color=RED,markersize=4,label='Default');ax.plot(x,w,'s',color=BLUE,markersize=4,label='B128')
 ax.axhline(1,color='0.5',linestyle='--',linewidth=.7);ax.axvline(7.5,color='0.65',linestyle=':',linewidth=.6)
 ax.set_yscale('log',base=2);ax.set_ylim(.95,19);ax.yaxis.set_major_locator(FixedLocator([1,2,4,8,16]));ax.yaxis.set_minor_locator(NullLocator());ax.set_yticklabels(['1','2','4','8','16'])
 ax.set_xticks(x);ax.set_xticklabels(labels,rotation=45,ha='right',rotation_mode='anchor');ax.set_ylabel('Stored-byte ratio\n(request/message)');ax.legend(frameon=False,loc='upper center',bbox_to_anchor=(.5,1.17),ncol=2)
 fig.subplots_adjust(left=.19,right=.985,bottom=.31,top=.84);save(fig,'fig_r19_normalization')
 # Same R11 test group in every panel. Query bars are observed within-run ranges.
 entries=data['figure_data']['RQ2_request_costs'];scopes=['default','B16_W24','B16_W27','tableB128_W27','percol128_W27'];xl=['Default','B16','B16/\nW128','B128','Body-\nonly'];trade=[]
 fig,axes=plt.subplots(1,3,figsize=(7.16,2.65));legend=[]
 for tag,label,color,marker in [('ohs21','A (OH)',RED,'o'),('v2r0421','B (Apr 21)',BLUE,'s')]:
  selected=[next(r for r in entries if r['tag']==tag and r['scope']==scope)for scope in scopes];xx=list(range(5));offset=-.045 if tag=='ohs21'else.045;px=[v+offset for v in xx]
  y0=[float(r['stored_bytes_over_default'])for r in selected];y1=[float(r['Q1p50_over_default'])for r in selected];y2=[float(r['peak_merge_GiB'])for r in selected]
  line=axes[0].plot(px,y0,marker=marker,color=color,linewidth=.9,markersize=3.8,label=label)[0];legend.append(line)
  low=[max(0,y-float(r['Q1_round_min_over_default']))for y,r in zip(y1,selected)];high=[max(0,float(r['Q1_round_max_over_default'])-y)for y,r in zip(y1,selected)]
  axes[1].errorbar(px,y1,yerr=[low,high],marker=marker,color=color,linewidth=.9,markersize=3.8,capsize=2,elinewidth=.7)
  axes[2].plot(px,y2,marker=marker,color=color,linewidth=.9,markersize=3.8)
  trade.append({'tag':tag,'points':selected,'drawn_x_offsets_only_for_overlap':offset,'Q1_errorbar_lower':[float(r['Q1_round_min_over_default'])for r in selected],'Q1_errorbar_upper':[float(r['Q1_round_max_over_default'])for r in selected]})
 for ax,title,ylabel in zip(axes,['(a) Stored bytes','(b) Exact-request retrieval','(c) Peak merge memory'],['Bytes / default','Q1 p50 / default','GiB']):
  ax.set_title(title,pad=7);ax.set_ylabel(ylabel);ax.set_xticks(range(5));ax.set_xticklabels(xl);ax.grid(axis='y',color='0.9',linewidth=.5);ax.set_axisbelow(True);ax.set_xlim(-.4,4.4)
 axes[0].set_ylim(0,1.08);axes[1].set_ylim(0,7);axes[2].set_ylim(0,4.3)
 fig.legend(legend,['A (OH)','B (Apr 21)'],frameon=False,ncol=2,loc='upper center',bbox_to_anchor=(.53,1.0));fig.subplots_adjust(left=.075,right=.99,bottom=.24,top=.77,wspace=.40);save(fig,'fig_r19_tradeoffs')
 # Paired single-schedule representation comparison and separate three-seed key check.
 cross=data['figure_data']['RQ3_interleaving'];extension=data['figure_data']['RQ3_seed_extension'];paired=[r for r in cross if r['order']in ['na25','na100','na400']]
 assert len(paired)==3
 fig,axes=plt.subplots(1,2,figsize=(7.16,2.75))
 primary=[]
 for i,label,color,marker in [(3,'W2, LDM on',RED,'o'),(2,'W128, LDM on',BLUE,'s')]:
  xx=[int(r['order'][2:])for r in paired];yy=[float(r['values'][i])for r in paired];assert all(y>0 for y in yy)
  axes[0].plot(xx,yy,marker=marker,color=color,linewidth=1,markersize=4,label=label);primary.append({'series':label,'target_mean_open_sessions':xx,'request_message_ratios':yy,'raw_ledger_rows':paired})
 axes[0].set_xticks([25,100,400]);axes[0].set_ylim(1,10);axes[0].set_ylabel('Stored-byte ratio\n(request/message)');axes[0].axhline(1,color='0.6',linestyle='--',linewidth=.6);axes[0].set_title('(a) Paired tables: SWE-agent, one schedule',pad=8)
 for tag,label,color,marker in [('full3g_r4','SWE-agent (3 GB)',RED,'o'),('full10g_v2','SWE-rebench (10 GB)',BLUE,'s')]:
  rr=sorted([r for r in extension if r['tag']==tag],key=lambda r:r['target_Na']);assert len(rr)==2
  xx=[r['target_Na']for r in rr];yy=[float(r['median'])for r in rr];lo=[y-float(r['minimum'])for y,r in zip(yy,rr)];hi=[float(r['maximum'])-y for y,r in zip(yy,rr)]
  axes[1].errorbar(xx,yy,yerr=[lo,hi],marker=marker,color=color,linewidth=1,markersize=4,capsize=3,elinewidth=.9,label=label)
 axes[1].set_xticks([100,400]);axes[1].set_ylim(1,5.5);axes[1].set_ylabel('Request-byte ratio\n(insertion/session key)');axes[1].set_title('(b) Request-only extension: three seeds, W128',pad=8)
 for ax in axes:
  ax.set_xlabel('Mean open sessions (target)');ax.legend(frameon=False,loc='upper left',fontsize=8.5);ax.grid(axis='y',color='0.9',linewidth=.5);ax.set_axisbelow(True)
 fig.subplots_adjust(left=.09,right=.99,bottom=.21,top=.84,wspace=.35);save(fig,'fig_r19_interleaving')
 manifest={'source_sha256':sources,'table_ledger_sha256':sha(datafile),'registered_inputs_sha256':data['source_sha256'],'generator_sha256':sha(Path(__file__)),'font':{'family':'Times New Roman','file':times,'file_sha256':sha(times),'minimum_point_size':8.5,'mathtext':'stix'},'normalization':{'nine_numeric_points_unchanged':True,'points':points,'labels':labels,'roles':'A=OpenHandsquerylog;B=Apr21querylog;*=five-sampleblocksweep'},'RQ2':{'test_group':'R11practical:allpanels2samequerylogs×same5settings,requesttablesonly','points':trade,'Q1_errorbars':data['facts']['Q1_errorbars'],'setting_axis':'Categoricalconfigurations;slightxoffsetonlyseparatesoverlappingseries;nosmoothedfit.','memory':'Largestsuccessfulindividualmerge-eventtrackedallocation,GiB;notRSS.'},'RQ3':{'panel_a':primary,'panel_a_protocol':'Onefixedsyntheticschedulepertarget25/100/400;noNa0/sessionloadpoint;W2andW128bothexplicitZSTD(3,w)withLDMon(e7codec;earlierlabelLDMoffwaswrong).','panel_b':extension,'panel_b_errorbars':'Medianandmin–maxof3actualscheduleseeds,notCI;requesttablesonly;nointerpolatedmissingcells.'},'new_measurements':False,'cloud':False,'public_update':False}
 for n,h in sources.items():assert sha(ROOT/n)==h,n
 (out/'fig_r19_sources.json').write_text(json.dumps(manifest,indent=2,ensure_ascii=False)+'\n');print(json.dumps({'status':'passed','figures':3,'font':'Times New Roman','saved_data_only':True},indent=2))
if __name__=='__main__':main()
