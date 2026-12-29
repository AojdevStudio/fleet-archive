import type { DiskStats } from "../bindings/DiskStats";
import type { HealthView } from "../bindings/HealthView";
import type { MachineView } from "../bindings/MachineView";
import { byteUnits, formatBytes, formatPercent } from "./format";

export function memoryUsedFraction(health: HealthView | null | undefined): number | null {
  if (health?.memoryTotalBytes == null || health.memoryAvailableBytes == null) return null;
  return 1 - health.memoryAvailableBytes / Math.max(1, health.memoryTotalBytes);
}

/** Prefer the OS root, then the first reported filesystem. */
export function primaryDisk(health: HealthView | null | undefined): DiskStats | undefined {
  return health?.disks.find((disk) => disk.mountPoint === "/" || /^[A-Z]:[\\/]?$/i.test(disk.mountPoint))
    ?? health?.disks[0];
}

export function diskUsedFraction(disk: DiskStats | undefined): number | null {
  return disk ? 1 - disk.availableBytes / Math.max(1, disk.totalBytes) : null;
}

/** One resource as text, with the share used when the machine gives a capacity. */
export interface ResourceUse { text: string; used: number | null }

export interface MachineUse { asOf: string; stale: boolean; cpu: ResourceUse; memory: ResourceUse; disk: ResourceUse }

const share = (used: number | null): ResourceUse => ({ text: used === null ? "Not read" : formatPercent(used * 100), used });

/**
 * What a machine uses, from whichever source reads it. Fleet's own connection gives free bytes and
 * no capacity, so those rows say what is free and never guess a percentage.
 */
export function machineUse(m: MachineView): MachineUse | null {
  if (m.native) {
    const r = m.native.reading;
    return r && {
      asOf: r.asOf,
      stale: r.stale,
      cpu: share(r.cpuPercent / 100),
      memory: { text: `${formatBytes(r.memoryAvailableBytes, byteUnits("memory"))} free`, used: null },
      disk: { text: `${formatBytes(r.diskFreeBytes, byteUnits("disk"))} free`, used: null },
    };
  }
  const h = m.health;
  return h && {
    asOf: h.asOf,
    stale: h.stale,
    cpu: share(h.cpuPercent === null ? null : h.cpuPercent / 100),
    memory: share(memoryUsedFraction(h)),
    disk: share(diskUsedFraction(primaryDisk(h))),
  };
}
