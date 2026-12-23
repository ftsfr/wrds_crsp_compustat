"""
Pull everything this pipeline needs from WRDS, over a single login.

The two pull modules hold the queries. They run here together because each WRDS
login sends a Duo request (see wrds_once.py).
"""

import pull_CRSP_Compustat
import pull_CRSP_stock

if __name__ == "__main__":
    pull_CRSP_stock.main()
    pull_CRSP_Compustat.main()
