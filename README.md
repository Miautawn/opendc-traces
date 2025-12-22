<img src="misc/logo.png" alt="Logo">

- [Energyless Workflow Traces](#energyless-workflow-traces)
- [Setup](#setup)
- [How to use](#how-to-use)
- [Workflow Details](#workflow-details)
  - [Fundamental-topology synthetic traces](#fundamental-topology-synthetic-traces)
  - [Scientific-topology synthetic traces](#scientific-topology-synthetic-traces)
  - [Real-world WTA traces](#real-world-wta-traces)
- [References](#references)

## Energyless Workflow Traces
This is a fork of the orignal OpenDC traces repository repurposed for the [Energyless](https://github.com/she-shank/energyless) project. 

This fork extends the original code to enable the creation of the following **workflow** traces:
- Diverse fundamental-topology synthetic traces (e.g. branching trees, long sequential chains, parallel stars)
- Diverse scientific-toplogy synthetic traces (e.g. MONTAGE, SIPHT, etc.) [[1]](#1)
- Select real-world traces from the [Workflow Trace Archive](https://wta.atlarge-research.com/) [[3]](#3)

Details about workflow trace generation can be found in the last [section](#workflow-details).

*Original project description:*
```
This repository also contains information regarding all traces used by the [OpenDC](https://github.com/atlarge-research/opendc) framework. In this repository, users can find many traces used in previous works, and scripts to generate new traces. 

Three types of traces are used:

- *Failure Traces:* are used to inject failures during OpenDC simulations. 

- *Carbon Traces:* are used to calculate the Carbon Emissions of data centers

- *Workload Traces:* Define the tasks OpenDC should execute, and when. 

For more information about OpenDC look [here](https://github.com/atlarge-research/opendc). For OpenDC documentation see [this](https://atlarge-research.github.io/opendc/docs/category/documentation).
```

## Setup
Just a native `venv` :)

```bash
python -m venv myenv
source myenv/bin/activate

pip install -r requirements.txt
```

## How to use

The repository is a mixbag of different utilities for parsing and generating different OpenDC traces. To make it easy, you only need to run 1 script to to it all!

Simply run this from the project root:
```sh
python workload/generate_synthetic_workflow_examples.py
```

The resulting traces will be stored in the `synthetic_workflow_traces` output directory at the project root.

## Workflow Details

### Fundamental-topology synthetic traces

**Balanced Tree**  
*A tree-shaped workflow with hierarchical dependencies.*

<img src="misc/tree_dag.png" alt="Tree" width="500">

Trace variations:
| parameter           | value   |
| ------------------- | ------- |
| children_per_branch | [2,3,5] |
| depth               | [2,3,4] |

Trace parameters:
| parameter    | value                                            |
| ------------ | ------------------------------------------------ |
| duration     | Root: 1h-2h (uniform), Child: 30min-2h (uniform) |
| cpu_count    | 1                                                |
| cpu_capacity | 500 MHz                                          |
| mem_capacity | 200 MB                                           |

---

**Mostly Parallel**  
*Many independent tasks feeding into a single aggregation task.*

<img src="misc/mostly_parallel_dag.png" alt="mostly_parallel" width="500">

Trace variations:
| parameter | value         |
| --------- | ------------- |
| n_workers | [6,12,30,100] |

Trace parameters:
| parameter    | value                                  |
| ------------ | -------------------------------------- |
| duration     | Worker: 2h-4h (uniform), Aggreator: 1h |
| cpu_count    | 1                                      |
| cpu_capacity | Worker: 1000 MHz, Aggregator: 500 MHz  |
| mem_capacity | Worker: 500 MB, Aggregator: 200 MB     |

---
**Highly Dependant**  
*A long chain of dependent tasks.*

<img src="misc/highly_dependant_dag.png" alt="highly_dependant" width="500">

Trace variations:
| parameter | value            |
| --------- | ---------------- |
| length    | [5, 10, 20, 500] |

Trace parameters:
| parameter    | value           |
| ------------ | --------------- |
| duration     | 2h-8h (uniform) |
| cpu_count    | 1               |
| cpu_capacity | 1000 MHz        |
| mem_capacity | 500 MB          |


---
**Random DAG**  
*A workload of both dependant and independant tasks*

<img src="misc/random_dag.png" alt="random_dag" width="500">

Trace variations:
| parameter        | value                   |
| ---------------- | ----------------------- |
| n_tasks          | [10, 15, 25]            |
| edge_probability | [0.05, 0.12, 0.25, 0.5] |
| seed             | [0, 1]                  |

Trace parameters:
| parameter    | value                     |
| ------------ | ------------------------- |
| duration     | 1h-3h (uniform)           |
| cpu_count    | 1                         |
| cpu_capacity | 1,000-1,500 MHz (uniform) |
| mem_capacity | 500-2,500 MB (uniform)    |

---
**Carbon-test Long**  
*Long-running linear workflows for carbon-aware testing.*

<img src="misc/carbon_long_dag.png" alt="carbon_long" width="500">

Trace variations:
| parameter        | value        |
| ---------------- | ------------ |
| n_tasks          | [80, 120]    |
| edge_probability | [0.20, 0.30] |
| seed             | [0, 1]       |

Trace parameters:
| parameter    | value                     |
| ------------ | ------------------------- |
| duration     | 1h-4h (uniform)           |
| cpu_count    | 1                         |
| cpu_capacity | 1000 - 3000 MHz (uniform) |
| mem_capacity | 1000 - 9000 MB (uniform)  |

---
**Carbon-test Chains**  
*Workflows with explicit long dependency chains for carbon-aware testing.*

<img src="misc/carbon_chains_dag.png" alt="carbon_chain" width="500">

Trace variations:
| parameter    | value    |
| ------------ | -------- |
| n_chains     | [2, 4]   |
| chain_length | [10, 15] |
| seed         | [0, 1]   |

Trace parameters:
| parameter    | value                     |
| ------------ | ------------------------- |
| duration     | 15min-45min (uniform)     |
| cpu_count    | [1, 2] (uniform)          |
| cpu_capacity | 1500 - 2500 MHz (uniform) |
| mem_capacity | 2000 - 6000 MB (uniform)  |

---

For each of the trace toplogy, we produce 3 variants:  
1. No task deadline (not defferable)
2. Task deadline (critical path + 24h padding) (defferable)

Additionally, the fragments are created rudamentary: each task has single fragment where `fragment.cpu_usage = tasks.cpu_capacity`

### Scientific-topology synthetic traces

We've taken inspiration from S. Abrishami et al. [[1]](#1) and collected the same scientific workflow toplogy traces that they used in their experiments. The traces themselves originally belong to and were taken from Pegasus project [[2]](#2) [workflow galery](https://pegasus.isi.edu/workflow_gallery/).

We use the historical link [here](https://web.archive.org/web/20180902053856/http://confluence.pegasus.isi.edu/display//pegasus/WorkflowGenerator) to download different scientific trace topologies which are stored in the `workload/real_world_workflow_seeds/` directory as `.dax` files which we parse out into OpenDC traces at runtime.

We extract the original trace's runtime for each task, but have to manually impute the raw resource usage as this information is not present in the afformentioned trace files.

Trace variations:
| parameter | value          |
| --------- | -------------- |
| n_tasks   | [50, 200, 500] |

Trace parameters:
| parameter    | value    |
| ------------ | -------- |
| cpu_count    | 1        |
| cpu_capacity | 1000 MHz |
| mem_capacity | 500 MB   |


**CYBERSHAKE**  
*The CyberShake workflow is used by the Southern Calfornia Earthquake Center to characterize earthquake hazards in a region.*

<img src="misc/cybershake_dag.png" width="500">

---

**GENOME**  
*The epigenomics workflow created by the USC Epigenome Center and the Pegasus Team is used to automate various operations in genome sequence processing.*

<img src="misc/genome_dag.png" width="500">

---

**LIGO**  
*LIGO workflow is used to generate and analyze gravitational waveforms from data collected during the coalescing of compact binary systems.*

<img src="misc/ligo_dag.png" width="500">

---

**MONTAGE**  
*The Montage application created by NASA/IPAC stitches together multiple input images to create custom mosaics of the sky.*

<img src="misc/montage_dag.png" width="500">

---

**SIPHT**  
*The SIPHT workflow, from the bioinformatics project at Harvard, is used to automate the search for untranslated RNAs (sRNAs) for bacterial replicons in the NCBI database.*

<img src="misc/sipht_dag.png" width="500">

---

For each of the trace toplogy, we produce 3 variants:  
1. No task deadline (not defferable)
2. Task deadline (critical path + 24h padding) (defferable)

Additionally, the fragments are created rudamentary: each task has single fragment where `fragment.cpu_usage = tasks.cpu_capacity`

### Real-world WTA traces

Finally, we take select real-world workflow traces from the [Workflow Trace Archive](https://wta.atlarge-research.com/) [[3]](#3) and parse them out into OpenDC format.

> Since Energyless project mainly aims at producing better carbon-aware workflow scheduler, we pick real-world traces that have timely task arrival properties as otherwise there is no "room" for intelligent scheduling when multiple workflows don't compete for execution time.

The following traces are used:
| name                       | description                                                                                                                                                                                                                                              |
| -------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Galaxy** [[4]](#4)       | Traces from different biomedical research workflows, executed on the public Galaxy server in Europe.                                                                                                                                                     |
| **Shell** [[5]](#5)        | Chronos is a trace from Shell's Chronos IoT production system. It contains pipelines where sensor data is obtained, checked if values are within range (e.g. temperature, operational status, etc.), and the outcomes are written to persistent storage. |
| **Spec_trace_1** [[6]](#6) | This workload was used in the 2017 ICPE paper titles "An experimental performance evaluation of autoscaling policies for complex workflows" by Ilyushkin et al. It features a combination of LIGO, SIPHT, and Montage executes on the DAS5 supercomputer |
| **Spec_trace_2** [[7]](#7) | ^^                                                                                                                                                                                                                                                       |


The traces themselves can be found in the `workload/workflow_trace_archive_traces` directory as `.zip` files which are parsed out into OpenDC format at runtime.

We attempt to keep as much original information as present in the trace files when parsing them out into OpenDC format, however, all traces provide the same level or completeness of information which is required, thus we impute the missing pieces manually.

Because different traces use different resource levels (especially CPU related) such as CPU cores, CPU-time or CPU threads, we normalize them into required CPU capacity (OpenDC standard) by using a reference host machine specified below. To illustrate, if the trace specifies that a task uses 50% of a core, we interpret that as 50% MHz of the max (2100 MHz) capacity of our reference host.
```python
class MockHardwareSpecs(IntEnum):
    CPU_CORES = 16
    CPU_CAPACITY = 2100  # Mhz
    MEMORY = 140457600000  # Bytes
```

Trace parameters:
| parameter    | value                                                                                                              |
| ------------ | ------------------------------------------------------------------------------------------------------------------ |
| duration     | native                                                                                                             |
| cpu_count    | native or 1-5 (uniform) if missing                                                                                 |
| cpu_capacity | native or cpu_count * 2100 MHz if missing                                                                          |
| mem_capacity | native or 10MB-10GB if missing                                                                                     |
| deadline     | **latest start time** of each task, where target finish time is the critical path * 1.5 of the parent **workflow** |

Additionally, the fragments are created rudamentary: each task has single fragment where `fragment.cpu_usage = tasks.cpu_capacity`

## References
<a id="1">[1]</a> 
S. Abrishami, M. Naghibzadeh and D. H. J. Epema, "Cost-Driven Scheduling of Grid Workflows Using Partial Critical Paths," in IEEE Transactions on Parallel and Distributed Systems, vol. 23, no. 8, pp. 1400-1414, Aug. 2012, doi: 10.1109/TPDS.2011.303.

<a id="2">[2]</a> 
Deelman, E., Vahi, K., Rynge, M., Mayani, R., Ferreira da Silva, R., Papadimitriou, G., & Livny, M. (2019). The Evolution of the Pegasus Workflow Management Software. Computing in Science Engineering, 21(4), 22–36. https://doi.org/10.1109/MCSE.2019.2919690

<a id="3">[3]</a> 
Laurens Versluis and Roland Mathá and Sacheendra Talluri and Tim Hegeman and Radu Prodan and Ewa Deelman and Alexandru Iosup (2019). The Workflow Trace Archive: Open-Access Data from Public and Private Computing Infrastructures -- Technical Report, https://arxiv.org/abs/1906.07471

<a id="4">[4]</a> 
Jaro Bosch, & Laurens Versluis. (2020). Workflow Trace Archive Galaxy trace [Data set]. Zenodo. https://doi.org/10.5281/zenodo.4300238

<a id="5">[5]</a> 
Shenjun Ma, Alexey Ilyushkin, Alexander Stegehuis, & Alexandru Iosup. (2019). Workflow Trace Archive shell trace [Data set]. Zenodo. https://doi.org/10.5281/zenodo.3254576

<a id="6">[6]</a> 
Alexey Ilyushkin, Ahmed Ali-Eldin, Nikolas Herbst, Alessandro Vittorio Papadopoulos, Bogdan Ghit, Dick H. J. Epema, & Alexandru Iosup. (2019). Workflow Trace Archive spec_trace-1 trace [Data set]. Zenodo. https://doi.org/10.5281/zenodo.3254584

<a id="7">[7]</a> 
Alexey Ilyushkin, Ahmed Ali-Eldin, Nikolas Herbst, Alessandro Vittorio Papadopoulos, Bogdan Ghit, Dick H. J. Epema, & Alexandru Iosup. (2019). Workflow Trace Archive spec_trace-2 trace [Data set]. Zenodo. https://doi.org/10.5281/zenodo.3254594