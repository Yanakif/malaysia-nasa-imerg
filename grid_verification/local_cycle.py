"""Explicit local integration seam: use only injected provider simulation in Stage 6B."""
from imerg_incremental_live import prepare
from retained_grid import prepare_optional_grid

def verify_local_cycle(production,previous,next_names,ids,boundary,compute,capture,previous_grid,now):
    # Existing protected preparation runs FIRST. No grid state can become eligible on its failure.
    result,next_district,report=prepare(production,previous,True,next_names,ids,boundary,compute,now)
    grid,grid_report=prepare_optional_grid(previous_grid,previous,next_district,capture,now)
    return result,next_district,report,grid,grid_report
