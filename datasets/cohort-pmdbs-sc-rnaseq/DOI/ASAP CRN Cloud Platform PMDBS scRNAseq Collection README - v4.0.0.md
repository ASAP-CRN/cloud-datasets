# ASAP CRN Cloud PMDBS scRNAseq Collection

# README \- v4.0.0 [**10.5281/zenodo.23603993**](https://doi.org/10.5281/zenodo.23603993)

## Overview

The **PMDBS scRNAseq Collection** has been updated to **v4.0.0** with an updated preprocessing and cohort\_analysis workflow created curation artifiacts. for the **v6.0.0 [ASAP CRN Cloud Release](https://doi.org/10.5281/zenodo.23603899)**.

**ASAP Teams:** Team Hafler, Team Lee, Team Jakobsson, Team Scherzer, Team Hardy, Team Sulzer, Team Voet  
See [CRN Cloud Authorship List](https://storage.googleapis.com/asap-public-assets/wayfinding/CRN%20Cloud%20Authorship%20List.pdf) for the full list of contributing investigators/researchers by dataset.   
**ASAP CRN GitHub:** [github.com/ASAP-CRN](https://github.com/ASAP-CRN/)  
**Data Release Date:**  2026-12-15  
**ASAP CRN Cloud Release Number:** v6.0.0  
**ASAP CRN Release DOI:**  [10.5281/zenodo.8384742](https://doi.org/10.5281/zenodo.8384742)  
**Curated Data File Manifest:** [ASAP CRN Cloud File Manifest \- v3.1](https://docs.google.com/document/d/1E6Ok0hkiWWQ415q9-xPStMphJ_W_Wr-k7028ztww5pI/edit?usp=sharing)

### PMDBS scRNAseq Collection 

The raw scRNAseq data has been processed and harmonized to create a harmonized database of gene expression data.  The platformed data is summarized below as Raw Data, Curated Data, and QC Summaries below.  Code, explanations, and schematics for processing the platformed data can be found at the [ASAP-CRN sc-rnaseq-wf](https://github.com/ASAP-CRN/sc-rnaseq-wf) repo.  Most Datasets were created with 10x technology.  One Dataset was created with Parse Bio technology, and preprocessed with alternate workflows ([ASAP-CRN split-pipe-wf](https://github.com/ASAP-CRN/split-pipe-wf/)**.**  

## Collection details

**scRNAseq Workflow Release** \- **v5.0.0**

* Release date:  2026-10-30  
  * GitHub release [link](https://github.com/ASAP-CRN/sc-rnaseq-wf/releases#release-sc_rnaseq_analysis-v5.0.0)  
  * Pipeline version: v5.0.0  
  * Cellranger v2.0.0  
  * Cellbender v1.0.1  
  * Counts to adata v1.2.0  
  * Cohort analysis v5.0.0  
  * split\_pipe v1.0.0 (https\://github.com/ASAP-CRN/split-pipe-wf/releases/tag/split\_pipe\_analysis-v1.0.0)  
  * postprocess v1.0.0 (https\://github.com/ASAP-CRN/split-pipe-wf/releases/tag/split\_pipe\_analysis-v1.0.0

### Collection Datasets list

* `hafler-pmdbs-sn-rnaseq-pfc`, DOI:[10.5281/zenodo.15490150](https://doi.org/10.5281/zenodo.15490150)  
  * `lee-pmdbs-sn-rnaseq`, DOI:[10.5281/zenodo.16744323](https://doi.org/10.5281/zenodo.16744323)  
  * `hardy-pmdbs-sn-rnaseq`, DOI:[10.5281/zenodo.16749080](https://doi.org/10.5281/zenodo.16749080)  
  * `scherzer-pmdbs-sn-rnaseq-mtg`, DOI: [10.5281/zenodo.16751625](https://doi.org/10.5281/zenodo.16751625)  
  * `jakobsson-pmdbs-sn-rnaseq`, DOI:[10.5281/zenodo.15162834](https://doi.org/10.5281/zenodo.15162834)  
  * `sulzer-pmdbs-sn-rnaseq`, DOI:[10.5281/zenodo.17612853](https://doi.org/10.5281/zenodo.17612853)  
  * `cohort-pmdbs-sc-rnaseq,` DOI:[10.5281/zenodo.23603993](https://doi.org/10.5281/zenodo.23603993) (collection doi)  
  * `(parsebio)` voet-pmdbs-sn-rnaseq-parsebio, DOI: [10.5281/zenodo.18988761](https://doi.org/10.5281/zenodo.18988761)

### 

### Curated Data 

Curated data is the result of processing the raw dataset contributions by ASAP CRN Workflows.  

For the scRNAseq Datasets the curated data can be categorized as “*preprocessed*” and “*processed*”, and “*integrated*”.  

***Preprocessed.***   
Pre-processing refers to the first stage of sequence alignment from the *raw* fastq files with cellranger for each sample. (Note the exception for ParseBio data.) The [preprocessing](https://github.com/ASAP-CRN/harmonized-wf-dev/blob/main/workflows/preprocess/preprocess.wdl) then includes a count correction due to ambient RNA molecules and random barcode swapping with \`[cellbender](https://cellbender.readthedocs.io/en/latest/introduction/index.html)\`. Bam file outputs from cellranger have been preserved and made available with this [update](https://github.com/ASAP-CRN/sc-rnaseq-wf/releases#release-sc_rnaseq_analysis-v5.0.0). 

***QC***.    
QC is performed merging all samples, and filtering the low quality cells we derive the QC-ed gene expression matrix for all cells in the dataset.  
The filtering cutoffs were chosen to be:

* Mitochondrial gene percentage \< 10%  
* Doublet\_scores \< 0.2 (calculated with \`[scrublet](https://scanpy.readthedocs.io/en/stable/api/generated/scanpy.pp.scrublet.html))  
* Total counts between 500, and 100,000  
* Number features per cell between 300 and 10,000

**Processed.**   
Processing refers to *feature selection*, yielding two key artifacts: an unprocessed (but QC-ed) data object containing all cells from all samples (e.g. \*merged\_adata\_object.h5ad) and a final processed anndata object containing the gene expression of highly variable genes for all cells (e.g. \*final.h5ad)  and as per the [ASAP-CRN pmdbs-sc-rnaseq-wf](https://github.com/ASAP-CRN/pmdbs-sc-rnaseq-wf).  Prior to feature selection the [MapMyCells](https://portal.brain-map.org/atlases-and-data/bkp/mapmycells) is run on the Whole Human Brain reference from Siletti et al ( previously SEA-AD) reference to make an assumption-minimized inference to brain cell types from the full gene-expression count matrices.   
Feature selection found the top genes with the [highly\_variable\_genes method from Pearson's residuals](https://scanpy.readthedocs.io/en/stable/generated/scanpy.experimental.pp.highly_variable_genes.html#scanpy.experimental.pp.highly_variable_genes) on the pre-processed counts.

***Integrated***. The integrated data represents batch-corrected aggregated, and annotated data.  In the workflow we call this entire process the “cohort analysis”, and the key steps of integration take place in the “[clustering](https://github.com/ASAP-CRN/harmonized-wf-dev/blob/main/workflows/cohort_analysis/cluster_data/cluster_data.wdl)” workflow.   
The full *integration* is achieved through the following steps:

1. Batch correction on the aggregate data with a variation of the the scVI [method](https://docs.scvi-tools.org/en/stable/user_guide/models/scvi.html) with spike-in Dopaminergic representation,  
2. Annotation:  
   1. Assigning remaining “UNKNOWN” cell-types (due to poor MMC fidelity) using scANVI.  
   2. Cluster annotations are created creating embeddings neighbor graph), clustering on the neighbor graph at multiple Leiden resolutions, finding a UMAP embedding for visualization  
   3. A Dopaminergic annotation based on an auxiliary Siletti et al reference.  
3. An additional Harmony integration step is performed to make alternative batch equalization to \`scVI\`, which also enables quantitative assessment of the batch related variance with respect to preservation of biological variance (via \`scib-metrics\`)

   
***QC Summaries.*** (Plots)   
As advertisements to the harmonized data a family of plots illustrating the Quality Control (QC) statistics and an overall illustration of the dataset.  Embedding plots showcasing the distribution of batch labels, doublet scores, cell types, total Count, N Feature, percent-mitochondria, percent-ribosome, and samples are generated.  As are a scatter of UMI count vs Gene count, and violin plots for the preprocessing QC metrics.

***Final Artifacts***  
The harmonized data is benchmarked with [scib-metrics](https://scib-metrics.readthedocs.io/en/stable/index.html) tools to characterize the quality of biological conservation and batch equalization.  A visual summary and table are available (e.g. \*..scib\_report.csv )  The “output” artifacts have “counts”, “normalized counts”, PCs, scVI embeddings, and Harmony equalized PCs available (e.g. `*.final.h5ad`.)

### Raw Data

The *raw* data refers to the fastq files transferred by each ASAP CRN Team.  These data are available with the caveat that they are stored in “requester pays” buckets on the google cloud platform.   A google cloud billing account will need to be registered to access these data.  More information is available [HERE](https://workbench.verily.com/workspaces/asap-crn-reference-workspace/resources/9099df22-8412-4c7c-adb7-810f261d0820/docs/how-to-access-and-analyze-raw-files-in-verily-workbench.html).  gs://`asap-raw-<team_name>-<source>-<dataset_name>`  
 

### Metadata & Data Dictionary

The ASAP CRN Common Data Elements ([CDE](https://docs.google.com/spreadsheets/d/1c0z5KvRELdT2AtQAH2Dus8kwAyyLrR0CROhKOjpU4Vc/edit?usp=sharing)) outlines the variables which are harmonized across the ASAP CRN.  These metadata enable the harmonization of the data submitted by multiple teams. The metadata consists of five tables, which are described below.

Metadata refers to descriptive information about the overall study, individual samples, all protocols, and references to processed and raw data file names. Metadata was aggregated using the table-based submission for each team's dataset.  The tables \- STUDY, PROTOCOL, SUBJECT, SAMPLE, DATA ,etc. \- can be thought of as spreadsheets, and each table is prepared as simple .csv files which constitute the tables outlined in the [ASAP CRN CDE](https://docs.google.com/spreadsheets/d/1c0z5KvRELdT2AtQAH2Dus8kwAyyLrR0CROhKOjpU4Vc/edit?usp=sharing).   These have been aggregated across submissions and unique ASAP IDs generated for each dataset, team, subject and sample.  I.e. ASAP\_dataset\_id, ASAP\_team\_id, ASAP\_subject\_id, and ASAP\_sample\_id. 

The metadata can be browsed on [ASAP CRN Cloud](https://cloud.parkinsonsroadmap.org/collections/prod-cohort-pmdbs-sc-rnaseq/overview) *Explorer* and exposed in [Verily Workbench](https://workbench.verily.com/workspaces/asap-crn-reference-workspace).

[This document.](https://docs.google.com/document/d/1qORtlNaEQEUIjZuDGBR9RQPXe7cpGk9EaqoAswKLUDs/edit?usp=sharing)

