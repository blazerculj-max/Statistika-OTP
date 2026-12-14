// izrezi.swift — izreže motiv (igralca) iz fotografij z izrezom, vgrajenim v
// macOS (Vision, enako kot "izreži motiv" v Fotografijah). Brez prenosa modelov.
// Uporaba: swift scripts/izrezi.swift <vhodna mapa> <izhodna mapa>
// Vsak izpis: "ok <datoteka>" ali "napaka <datoteka> <razlog>".
import Foundation
import Vision
import CoreImage

let args = CommandLine.arguments
guard args.count == 3 else { print("uporaba: izrezi <vhod> <izhod>"); exit(1) }
let vhod = URL(fileURLWithPath: args[1]), izhod = URL(fileURLWithPath: args[2])
let ctx = CIContext()
let srgb = CGColorSpace(name: CGColorSpace.sRGB)!
for f in try FileManager.default.contentsOfDirectory(at: vhod, includingPropertiesForKeys: nil).sorted(by: { $0.path < $1.path }) {
    guard let slika = CIImage(contentsOf: f) else { print("napaka", f.lastPathComponent, "neberljiva"); continue }
    let handler = VNImageRequestHandler(ciImage: slika)
    let zahteva = VNGenerateForegroundInstanceMaskRequest()
    do {
        try handler.perform([zahteva])
        guard let rez = zahteva.results?.first, !rez.allInstances.isEmpty else { print("napaka", f.lastPathComponent, "brez-motiva"); continue }
        let buf = try rez.generateMaskedImage(ofInstances: rez.allInstances, from: handler, croppedToInstancesExtent: false)
        try ctx.writePNGRepresentation(of: CIImage(cvPixelBuffer: buf), to: izhod.appendingPathComponent(f.deletingPathExtension().lastPathComponent + ".png"),
                                       format: .RGBA8, colorSpace: srgb)
        print("ok", f.lastPathComponent, rez.allInstances.count)
    } catch {
        print("napaka", f.lastPathComponent, error.localizedDescription)
    }
}
