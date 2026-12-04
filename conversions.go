package main

func rawModeToString(mode uint8) string {
	switch mode {
	case 0:
		return "heat" // heat source: "system in control"
	case 1:
		return "cool"
	case 2:
		return "auto"
	case 3:
		return "electric" // electric heat only - fan coil system
		// on a furnace system perhaps this is furnace only - untested
	case 4:
		return "heatpump" // heat pump only
	case 5:
		return "off"
	default:
		return "unknown"
	}
}

func stringModeToRaw(mode string) (uint8, bool) {
	switch mode {
	case "heat":
		return 0, true
	case "cool":
		return 1, true
	case "auto":
		return 2, true
	case "off":
		return 5, true
	default:
		return 5, false
	}
}

func rawFanModeToString(mode uint8) string {
	switch mode {
	case 0:
		return "Auto"
	case 1:
		return "Low"
	case 2:
		return "Medium"
	case 3:
		return "High"
	default:
		return "unknown"
	}
}

func stringFanModeToRaw(mode string) (uint8, bool) {
	switch mode {
	case "auto", "Auto":
		return 0, true
	case "low", "Low":
		return 1, true
	case "med", "medium", "Medium":
		return 2, true
	case "high", "High":
		return 3, true
	default:
		return 0, false
	}
}

// rawActionToString decodes the zone's action bits (Mode >> 5). Codes 1 and 2
// are compressor stages, not "cooling": on a heat pump they appear in heat mode
// too - observed 2026-12-04 with rawMode 32 (code 1, mode heat) while the heat
// pump ran with the electric strips on. So the direction comes from the mode.
// Auto mode carries no direction in these bits; it keeps the old "cooling".
func rawActionToString(action, mode uint8) string {
	switch action {
	case 0:
		return "idle"
	case 1, 2:
		switch rawModeToString(mode) {
		case "heat", "heatpump", "electric":
			return "heating"
		default:
			return "cooling"
		}
	default:
		return "heating" // electric heat only - fan coil system
		// on a furnace system perhaps this is furnace only - untested
	}
}
