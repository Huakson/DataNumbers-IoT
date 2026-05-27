import { api } from "@/lib/api";
import type { DashboardSnapshot } from "../types";

export const dashboardService = {
  async snapshot(window = "24h"): Promise<DashboardSnapshot> {
    const { data } = await api.get<DashboardSnapshot>(
      `/api/data/dashboard?window=${encodeURIComponent(window)}`,
    );
    return data;
  },
};
