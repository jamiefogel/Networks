# -*- coding: utf-8 -*-
"""
Created on Fri Sep 19 12:26:25 2025

@author: p13861161
"""


import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns


# This all draws from the file loaded on line 355 of \\storage6\usuarios\labormkt_rafaelpereira\NetworksGit\Code\do_all_2013to2016.py

mle_data_filename = '/home/DLIPEA/p13861161/labormkt/labormkt_rafaelpereira/NetworksGit/Data/derived/earnings_panel/panel_3states_2013to2016_new_level_0.csv'
data_full = pd.read_csv(mle_data_filename)

df = data_full.loc[(data_full.year==2016) & (data_full.gamma>0), ['wid_masked', 'jid_masked', 'year','real_hrly_wage_dec','iota', 'gamma','occ2Xmeso']]

def compute_hhi(df, market, earnings):
    # Unweighted HHI
    job_counts = df.groupby([market, "jid_masked"]).size().reset_index(name="job_count")
    job_counts["job_share"] = job_counts.groupby(market)["job_count"].transform(lambda x: x / x.sum())
    job_counts["job_share_sq"] = job_counts["job_share"] ** 2
    hhi_unweighted = job_counts.groupby(market)["job_share_sq"].sum().reset_index(name="HHI_unweighted")

    # Payroll-weighted HHI
    payroll = df.groupby([market, "jid_masked"])[earnings].sum().reset_index()
    payroll["payroll_share"] = payroll.groupby(market)[earnings].transform(lambda x: x / x.sum())
    payroll["payroll_share_sq"] = payroll["payroll_share"] ** 2
    hhi_weighted = payroll.groupby(market)["payroll_share_sq"].sum().reset_index(name="HHI_weighted")

    # Merge
    hhi = pd.merge(hhi_unweighted, hhi_weighted, on=market)

    # Add market-level shares of total employment/payroll
    emp_per_market = df.groupby(market)["wid_masked"].nunique().reset_index(name="employment")
    payroll_per_market = df.groupby(market)[earnings].sum().reset_index(name="payroll")

    total_emp = emp_per_market["employment"].sum()
    total_payroll = payroll_per_market["payroll"].sum()

    emp_per_market["emp_share_total"] = emp_per_market["employment"] / total_emp
    payroll_per_market["payroll_share_total"] = payroll_per_market["payroll"] / total_payroll

    hhi = (
        hhi
        .merge(emp_per_market[[market, "emp_share_total"]], on=market)
        .merge(payroll_per_market[[market, "payroll_share_total"]], on=market)
    )

    return hhi

# Run for both definitions
hhi_gamma = compute_hhi(df, "gamma", "real_hrly_wage_dec")
hhi_occ2meso = compute_hhi(df, "occ2Xmeso", "real_hrly_wage_dec")



# Histograms (employment-weighted)
plt.figure(figsize=(10,6))
plt.hist(hhi_gamma["HHI_weighted"], bins=30, weights=hhi_gamma["emp_share_total"],
         alpha=0.5, label="Gamma", density=True)
plt.hist(hhi_occ2meso["HHI_weighted"], bins=30, weights=hhi_occ2meso["emp_share_total"],
         alpha=0.5, label="Occ2Xmeso", density=True)
plt.legend()
plt.title("Employment-weighted distribution of HHIs (Payroll-weighted)")
plt.xlabel("HHI")
plt.ylabel("Density")
plt.show()


# Histograms
plt.figure(figsize=(10,6))
plt.hist(hhi_gamma["HHI_unweighted"], bins=30, weights=hhi_gamma["emp_share_total"],
         alpha=0.5, label="Gamma", density=True)
plt.hist(hhi_occ2meso["HHI_unweighted"], bins=30, weights=hhi_occ2meso["emp_share_total"],
         alpha=0.5, label="Occ2Xmeso", density=True)
plt.legend()
plt.title("Employment-weighted distribution of HHIs")
plt.xlabel("HHI")
plt.ylabel("Density")
plt.show()


# Histograms
plt.figure(figsize=(10,6))
plt.hist(hhi_gamma["HHI_unweighted"], bins=30,
         alpha=0.5, label="Gamma", density=True)
plt.hist(hhi_occ2meso["HHI_unweighted"], bins=30,
         alpha=0.5, label="Occ2Xmeso", density=True)
plt.legend()
plt.title("Distribution of HHIs")
plt.xlabel("HHI")
plt.ylabel("Density")
plt.show()
