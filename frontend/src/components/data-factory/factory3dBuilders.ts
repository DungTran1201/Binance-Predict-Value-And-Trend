import * as THREE from 'three';
import { ConnectionWire, StationInfo } from './dataFactoryTypes';

export interface AnimatedStationHandle {
  mesh: THREE.Group;
  info: StationInfo;
  coreMesh: THREE.Mesh;
  animate: (elapsed: number, delta: number, active: boolean) => void;
}

export interface ConveyorBeltHandle {
  curve: THREE.LineCurve3;
  rollTextures: THREE.Mesh[];
  conn: ConnectionWire;
}

const makeSteelMat = (color = '#1F2937', emissive?: string, emissiveIntensity = 0.12) =>
  new THREE.MeshStandardMaterial({
    color,
    roughness: 0.38,
    metalness: 0.68,
    ...(emissive ? { emissive: new THREE.Color(emissive), emissiveIntensity } : {})
  });

const makeAccentMat = (color: string, opacity = 0.85) =>
  new THREE.MeshStandardMaterial({
    color,
    emissive: new THREE.Color(color),
    emissiveIntensity: 0.45,
    roughness: 0.25,
    metalness: 0.4,
    transparent: opacity < 1,
    opacity
  });

function createStationLabelSprite(info: StationInfo): THREE.Sprite {
  const canvas = document.createElement('canvas');
  canvas.width = 320;
  canvas.height = 84;
  const ctx = canvas.getContext('2d');
  if (ctx) {
    ctx.fillStyle = 'rgba(11, 14, 17, 0.90)';
    ctx.strokeStyle = info.color;
    ctx.lineWidth = 3;
    ctx.beginPath();
    ctx.roundRect(4, 4, 312, 76, 10);
    ctx.fill();
    ctx.stroke();

    ctx.fillStyle = info.color;
    ctx.font = 'bold 24px monospace';
    ctx.textAlign = 'center';
    ctx.fillText(info.code, 160, 34);

    ctx.fillStyle = '#EAECEF';
    ctx.font = 'bold 18px sans-serif';
    ctx.fillText(info.name, 160, 62);
  }
  const texture = new THREE.CanvasTexture(canvas);
  const mat = new THREE.SpriteMaterial({ map: texture, transparent: true });
  const sprite = new THREE.Sprite(mat);
  sprite.position.set(0, info.size[1] + 1.55, 0);
  sprite.scale.set(3.8, 1.0, 1);
  return sprite;
}

/**
 * Build industrial factory floor plate, hazard lane markers, and overhead structural framing.
 */
export function buildFactoryEnvironment(scene: THREE.Scene): void {
  const gridHelper = new THREE.GridHelper(54, 54, '#1E293B', '#111827');
  gridHelper.position.y = -0.02;
  scene.add(gridHelper);

  // Main factory slab
  const floorGeo = new THREE.BoxGeometry(38, 0.2, 26);
  const floorMat = new THREE.MeshStandardMaterial({
    color: '#0D1218',
    roughness: 0.88,
    metalness: 0.15
  });
  const floor = new THREE.Mesh(floorGeo, floorMat);
  floor.position.set(0, -0.14, -3.5);
  scene.add(floor);

  // Industrial safety border strip around factory floor
  const borderEdges = new THREE.EdgesGeometry(new THREE.BoxGeometry(37.6, 0.05, 25.6));
  const borderLine = new THREE.LineSegments(
    borderEdges,
    new THREE.LineBasicMaterial({ color: '#263242' })
  );
  borderLine.position.set(0, 0.01, -3.5);
  scene.add(borderLine);

  // Subtle industrial gantry pillars at the 4 factory corners
  const pillarGeo = new THREE.CylinderGeometry(0.18, 0.22, 6.2, 8);
  const pillarMat = makeSteelMat('#242E3D');
  const corners: [number, number][] = [
    [-18.2, -15.6],
    [18.2, -15.6],
    [-18.2, 8.6],
    [18.2, 8.6]
  ];
  corners.forEach(([x, z]) => {
    const p = new THREE.Mesh(pillarGeo, pillarMat);
    p.position.set(x, 3.0, z);
    scene.add(p);
  });
}

/**
 * Build an industrial 3D machine model tailored to each Data Factory station.
 */
export function buildStationMachine(info: StationInfo): AnimatedStationHandle {
  const group = new THREE.Group();
  group.position.set(...info.position);

  const [sx, sy, sz] = info.size;

  // 1. Industrial plinth + hazard trim
  const plinth = new THREE.Mesh(
    new THREE.BoxGeometry(sx + 0.3, 0.26, sz + 0.3),
    makeSteelMat('#161E27')
  );
  plinth.position.y = 0.13;
  group.add(plinth);

  const trim = new THREE.Mesh(
    new THREE.BoxGeometry(sx + 0.42, 0.06, sz + 0.42),
    makeAccentMat(info.color, 0.72)
  );
  trim.position.y = 0.03;
  group.add(trim);

  // Primary clickable core mesh (fallback / main body)
  let coreMesh: THREE.Mesh;
  let animHook: (elapsed: number, delta: number, active: boolean) => void = () => {};

  switch (info.id) {
    case 'st_01_sources': {
      // Satellite Receiver Tower + Rotating Radar Dish
      coreMesh = new THREE.Mesh(
        new THREE.CylinderGeometry(0.75, 1.05, 1.5, 8),
        makeSteelMat('#1E293B', info.color, 0.16)
      );
      coreMesh.position.y = 1.0;
      group.add(coreMesh);

      const mast = new THREE.Mesh(new THREE.CylinderGeometry(0.14, 0.2, 1.2, 8), makeSteelMat('#334155'));
      mast.position.y = 2.1;
      group.add(mast);

      const dishPivot = new THREE.Group();
      dishPivot.position.y = 2.65;
      const dish = new THREE.Mesh(
        new THREE.CylinderGeometry(0.95, 0.22, 0.35, 16),
        makeAccentMat(info.color, 0.9)
      );
      dish.rotation.x = Math.PI / 4;
      dishPivot.add(dish);
      group.add(dishPivot);

      animHook = (_e, delta, active) => {
        if (active) dishPivot.rotation.y += delta * 1.3;
      };
      break;
    }

    case 'st_01b_futures_mark': {
      // Derivatives Perpetual Gyro-Tower
      coreMesh = new THREE.Mesh(
        new THREE.CylinderGeometry(0.65, 0.85, 1.6, 12),
        makeSteelMat('#231C35', info.color, 0.2)
      );
      coreMesh.position.y = 1.05;
      group.add(coreMesh);

      const gyroRing = new THREE.Mesh(
        new THREE.TorusGeometry(0.95, 0.08, 10, 28),
        makeAccentMat(info.color)
      );
      gyroRing.position.y = 1.6;
      gyroRing.rotation.x = Math.PI / 3;
      group.add(gyroRing);

      animHook = (elapsed, delta, active) => {
        if (active) {
          gyroRing.rotation.z += delta * 1.6;
          gyroRing.rotation.y = Math.sin(elapsed * 1.5) * 0.4;
        }
      };
      break;
    }

    case 'st_01c_coinbase_ticker': {
      // Triple-Mast Cross-Venue Relay Array
      coreMesh = new THREE.Mesh(
        new THREE.BoxGeometry(sx * 0.72, 0.85, sz * 0.72),
        makeSteelMat('#182438', info.color, 0.18)
      );
      coreMesh.position.y = 0.68;
      group.add(coreMesh);

      const tips: THREE.Mesh[] = [];
      [-0.65, 0, 0.65].forEach((offset, idx) => {
        const rod = new THREE.Mesh(new THREE.CylinderGeometry(0.07, 0.1, 1.1 + idx * 0.2, 8), makeSteelMat('#475569'));
        rod.position.set(offset, 1.55 + idx * 0.1, 0);
        group.add(rod);
        const tip = new THREE.Mesh(new THREE.SphereGeometry(0.14, 12, 12), makeAccentMat(info.color));
        tip.position.set(offset, 2.15 + idx * 0.2, 0);
        group.add(tip);
        tips.push(tip);
      });

      animHook = (elapsed, _d, active) => {
        tips.forEach((tip, i) => {
          const mat = tip.material as THREE.MeshStandardMaterial;
          mat.emissiveIntensity = active ? 0.35 + 0.45 * Math.abs(Math.sin(elapsed * 3 + i)) : 0.1;
        });
      };
      break;
    }

    case 'st_02_normalize': {
      // Industrial Laser Scanner Gate / Archway
      coreMesh = new THREE.Mesh(
        new THREE.BoxGeometry(sx * 0.78, 0.45, sz * 0.78),
        makeSteelMat('#172330', info.color, 0.14)
      );
      coreMesh.position.y = 0.48;
      group.add(coreMesh);

      const leftCol = new THREE.Mesh(new THREE.BoxGeometry(0.35, 1.85, 0.45), makeSteelMat('#293548'));
      leftCol.position.set(0, 1.4, -sz * 0.3);
      const rightCol = new THREE.Mesh(new THREE.BoxGeometry(0.35, 1.85, 0.45), makeSteelMat('#293548'));
      rightCol.position.set(0, 1.4, sz * 0.3);
      const topBeam = new THREE.Mesh(new THREE.BoxGeometry(0.65, 0.32, sz * 0.8), makeSteelMat('#1E293B'));
      topBeam.position.set(0, 2.25, 0);
      group.add(leftCol, rightCol, topBeam);

      const laserBar = new THREE.Mesh(
        new THREE.BoxGeometry(0.12, 0.08, sz * 0.55),
        makeAccentMat('#00D8FF', 0.9)
      );
      laserBar.position.set(0, 1.35, 0);
      group.add(laserBar);

      animHook = (elapsed, _d, active) => {
        laserBar.position.y = active ? 1.15 + Math.sin(elapsed * 4.5) * 0.38 : 1.35;
      };
      break;
    }

    case 'st_03_broker': {
      // Central NATS JetStream Pressure Silo + Rotary Turbine Hub
      coreMesh = new THREE.Mesh(
        new THREE.CylinderGeometry(sx * 0.42, sx * 0.45, sy * 0.85, 24),
        makeSteelMat('#232018', info.color, 0.18)
      );
      coreMesh.position.y = 0.26 + (sy * 0.85) / 2;
      group.add(coreMesh);

      // Pressurized rings
      [0.85, 1.55, 2.2].forEach((yPos) => {
        const ring = new THREE.Mesh(
          new THREE.TorusGeometry(sx * 0.44, 0.07, 10, 28),
          makeAccentMat(info.color)
        );
        ring.rotation.x = Math.PI / 2;
        ring.position.y = yPos;
        group.add(ring);
      });

      const turbine = new THREE.Group();
      turbine.position.y = 0.26 + sy * 0.85 + 0.18;
      const blade1 = new THREE.Mesh(new THREE.BoxGeometry(2.2, 0.12, 0.28), makeAccentMat('#FCD535'));
      const blade2 = new THREE.Mesh(new THREE.BoxGeometry(0.28, 0.12, 2.2), makeAccentMat('#FCD535'));
      turbine.add(blade1, blade2);
      group.add(turbine);

      animHook = (_e, delta, active) => {
        if (active) turbine.rotation.y += delta * 1.1;
      };
      break;
    }

    case 'st_04_stream_processing': {
      // Dual-Drum Micro-Batch Processor & Sorting Deck
      coreMesh = new THREE.Mesh(
        new THREE.BoxGeometry(sx * 0.84, 0.9, sz * 0.84),
        makeSteelMat('#162620', info.color, 0.15)
      );
      coreMesh.position.y = 0.71;
      group.add(coreMesh);

      const drumGeo = new THREE.CylinderGeometry(0.48, 0.48, 1.3, 16);
      const drum1 = new THREE.Mesh(drumGeo, makeAccentMat('#0ECB81'));
      drum1.rotation.z = Math.PI / 2;
      drum1.position.set(0, 1.55, -0.55);
      const drum2 = new THREE.Mesh(drumGeo, makeAccentMat('#10B981'));
      drum2.rotation.z = Math.PI / 2;
      drum2.position.set(0, 1.55, 0.55);
      group.add(drum1, drum2);

      animHook = (_e, delta, active) => {
        if (active) {
          drum1.rotation.x += delta * 2.2;
          drum2.rotation.x -= delta * 2.2;
        }
      };
      break;
    }

    case 'st_05_medallion': {
      // 3-Tier Medallion Lakehouse Vault (Bronze / Silver / Gold Silos)
      coreMesh = new THREE.Mesh(
        new THREE.BoxGeometry(sx * 0.9, 0.75, sz * 0.88),
        makeSteelMat('#1B1D33', info.color, 0.14)
      );
      coreMesh.position.y = 0.64;
      group.add(coreMesh);

      const tiers: { z: number; h: number; color: string }[] = [
        { z: -1.1, h: 1.55, color: '#CD7F32' }, // Bronze
        { z: 0, h: 2.1, color: '#CBD5E1' }, // Silver
        { z: 1.1, h: 2.65, color: '#FCD535' } // Gold
      ];
      tiers.forEach((t) => {
        const silo = new THREE.Mesh(
          new THREE.CylinderGeometry(0.48, 0.48, t.h, 16),
          makeSteelMat('#1E293B', t.color, 0.22)
        );
        silo.position.set(0, 0.95 + t.h / 2, t.z);
        group.add(silo);
        const cap = new THREE.Mesh(new THREE.CylinderGeometry(0.52, 0.52, 0.14, 16), makeAccentMat(t.color));
        cap.position.set(0, 0.95 + t.h + 0.07, t.z);
        group.add(cap);
      });
      break;
    }

    case 'st_06_intelligence': {
      // Octagonal AI / Incremental Analytics Core + Orbiting Ring
      coreMesh = new THREE.Mesh(
        new THREE.CylinderGeometry(1.05, 1.2, 1.8, 8),
        makeSteelMat('#122620', info.color, 0.2)
      );
      coreMesh.position.y = 1.15;
      group.add(coreMesh);

      const orbRing = new THREE.Mesh(
        new THREE.TorusGeometry(1.35, 0.07, 10, 32),
        makeAccentMat('#10B981')
      );
      orbRing.position.y = 1.55;
      orbRing.rotation.x = Math.PI / 2.4;
      group.add(orbRing);

      animHook = (_e, delta, active) => {
        if (active) orbRing.rotation.z += delta * 1.4;
      };
      break;
    }

    case 'st_07_warehouse': {
      // Columnar DuckDB Warehouse Rack (4 Columnar Cylinders + Bridge)
      coreMesh = new THREE.Mesh(
        new THREE.BoxGeometry(sx * 0.86, 0.55, sz * 0.86),
        makeSteelMat('#282015', info.color, 0.15)
      );
      coreMesh.position.y = 0.54;
      group.add(coreMesh);

      const cols: [number, number][] = [
        [-0.7, -0.7],
        [0.7, -0.7],
        [-0.7, 0.7],
        [0.7, 0.7]
      ];
      cols.forEach(([x, z]) => {
        const col = new THREE.Mesh(
          new THREE.CylinderGeometry(0.32, 0.32, 1.4, 14),
          makeSteelMat('#334155', '#F59E0B', 0.2)
        );
        col.position.set(x, 1.45, z);
        group.add(col);
      });

      const bridge = new THREE.Mesh(new THREE.BoxGeometry(2.1, 0.25, 2.1), makeAccentMat('#F59E0B', 0.85));
      bridge.position.y = 2.25;
      group.add(bridge);
      break;
    }

    default: {
      // ST-08 Serving Gateway Server Rack & Broadcast Crown
      coreMesh = new THREE.Mesh(
        new THREE.BoxGeometry(sx * 0.8, 1.8, sz * 0.8),
        makeSteelMat('#291826', info.color, 0.2)
      );
      coreMesh.position.y = 1.15;
      group.add(coreMesh);

      const emitter = new THREE.Mesh(new THREE.OctahedronGeometry(0.5, 0), makeAccentMat(info.color));
      emitter.position.y = 2.55;
      group.add(emitter);

      animHook = (_e, delta, active) => {
        if (active) emitter.rotation.y += delta * 1.8;
      };
      break;
    }
  }

  // Label Sprite
  group.add(createStationLabelSprite(info));

  // Tag interactive parts for raycasting
  group.userData = { stationInfo: info };
  coreMesh.userData = { stationInfo: info };
  plinth.userData = { stationInfo: info };

  return { mesh: group, info, coreMesh, animate: animHook };
}

/**
 * Build an industrial raised conveyor belt with side rails, support stanchions, and belt slats.
 */
export function buildConveyorBelt(scene: THREE.Scene, conn: ConnectionWire): ConveyorBeltHandle {
  const p1 = new THREE.Vector3(conn.fromPos[0], 0.55, conn.fromPos[2]);
  const p2 = new THREE.Vector3(conn.toPos[0], 0.55, conn.toPos[2]);
  const curve = new THREE.LineCurve3(p1, p2);

  const dir = p2.clone().sub(p1);
  const length = dir.length();
  const mid = p1.clone().lerp(p2, 0.5);
  const angleY = Math.atan2(dir.x, dir.z);

  const conveyorGroup = new THREE.Group();
  conveyorGroup.position.copy(mid);
  conveyorGroup.rotation.y = angleY;

  // Rubber belt bed
  const beltBed = new THREE.Mesh(
    new THREE.BoxGeometry(0.68, 0.1, length),
    new THREE.MeshStandardMaterial({
      color: conn.pathType === 'batch' ? '#272D38' : '#11161D',
      roughness: 0.75,
      metalness: 0.25
    })
  );
  conveyorGroup.add(beltBed);

  // Side steel rails with subtle glowing accent
  const railGeo = new THREE.BoxGeometry(0.06, 0.16, length);
  const railMat = makeAccentMat(conn.color, 0.55);
  const leftRail = new THREE.Mesh(railGeo, railMat);
  leftRail.position.set(-0.37, 0.04, 0);
  const rightRail = new THREE.Mesh(railGeo, railMat);
  rightRail.position.set(0.37, 0.04, 0);
  conveyorGroup.add(leftRail, rightRail);

  // Support legs down to floor
  const legCount = Math.max(2, Math.floor(length / 4));
  const legGeo = new THREE.CylinderGeometry(0.045, 0.055, 0.52, 6);
  const legMat = makeSteelMat('#2C3646');
  for (let i = 0; i < legCount; i++) {
    const zPos = -length / 2 + ((i + 0.5) / legCount) * length;
    [-0.3, 0.3].forEach((xSide) => {
      const leg = new THREE.Mesh(legGeo, legMat);
      leg.position.set(xSide, -0.28, zPos);
      conveyorGroup.add(leg);
    });
  }

  // Animated roller slats along top of belt
  const rollTextures: THREE.Mesh[] = [];
  const slatCount = Math.max(4, Math.floor(length / 1.1));
  const slatGeo = new THREE.BoxGeometry(0.6, 0.02, 0.14);
  const slatMat = makeSteelMat('#334155');
  for (let i = 0; i < slatCount; i++) {
    const slat = new THREE.Mesh(slatGeo, slatMat);
    slat.position.set(0, 0.06, -length / 2 + (i / slatCount) * length);
    conveyorGroup.add(slat);
    rollTextures.push(slat);
  }

  scene.add(conveyorGroup);
  return { curve, rollTextures, conn };
}

/**
 * Build a 3D clickable data cargo package (crate with glowing tape strip & status LED).
 */
export function buildCargoPackage(color: string, isBatch: boolean): THREE.Group {
  const pkg = new THREE.Group();

  const crate = new THREE.Mesh(
    new THREE.BoxGeometry(isBatch ? 0.52 : 0.42, isBatch ? 0.38 : 0.32, isBatch ? 0.52 : 0.42),
    new THREE.MeshStandardMaterial({
      color: isBatch ? '#29303D' : '#1E2733',
      roughness: 0.45,
      metalness: 0.5,
      emissive: new THREE.Color(color),
      emissiveIntensity: 0.22
    })
  );
  pkg.add(crate);

  const band = new THREE.Mesh(
    new THREE.BoxGeometry(isBatch ? 0.54 : 0.44, 0.08, isBatch ? 0.14 : 0.12),
    makeAccentMat(color, 0.95)
  );
  band.position.y = isBatch ? 0.16 : 0.13;
  pkg.add(band);

  const led = new THREE.Mesh(
    new THREE.SphereGeometry(0.055, 8, 8),
    new THREE.MeshBasicMaterial({ color })
  );
  led.position.set(0.12, isBatch ? 0.21 : 0.18, 0.12);
  pkg.add(led);

  return pkg;
}
