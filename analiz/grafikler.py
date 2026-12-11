"""B1 ve B2 Spark çıktılarını Python grafiklerine dönüştürür."""
from pathlib import Path
import sys
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

root=Path(sys.argv[1])
a=pd.read_csv(root/"b1.csv")
b=pd.read_csv(root/"b2.csv")
heat=a.pivot_table(index="kategori",columns="saat",values="count",aggfunc="sum",fill_value=0).sort_index()
fig,ax=plt.subplots(figsize=(9,3.3))
im=ax.imshow(heat,aspect="auto",cmap="Blues")
ax.set_xticks(range(0,24,2));ax.set_yticks(range(len(heat)),heat.index)
ax.set_xlabel("Türkiye saati");fig.colorbar(im,ax=ax,label="Haber sayısı")
fig.tight_layout();fig.savefig(root/"b1.png",dpi=150);plt.close(fig)
shares=b[b.kaynak!="bilinmiyor"].pivot(index="kaynak",columns="kategori",values="pay").fillna(0)*100
fig,ax=plt.subplots(figsize=(9,3.6))
shares.plot.barh(stacked=True,ax=ax,cmap="tab20c")
ax.set_xlabel("Kaynağın yayınları içindeki pay (%)");ax.set_ylabel("");ax.legend(loc="upper center",bbox_to_anchor=(.5,-.24),ncol=5,fontsize=8,frameon=False)
fig.tight_layout();fig.savefig(root/"b2.png",dpi=150);plt.close(fig)
print(a.groupby('saat')['count'].sum().nlargest(3))
print(b[b.kaynak!="bilinmiyor"].nlargest(3,'pay'))
