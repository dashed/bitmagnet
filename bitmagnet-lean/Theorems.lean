import Lean

/-!
Prints a line of JSON for each promise of the modules that it is given: a public theorem that is
written out in the source, with the axioms that its proof rests on. `campaigns.py theorems` compares
them with `campaigns.txt`, and so does `campaigns.py proofs`, which runs this in `bitmagnet-proofs`.

A definition is not a promise, but it gets a line too if it rests on an axiom that is not one of the
usual three, or if the compiled program would run other code than what the theorems are about.
-/

open Lean

def usual : List Name := [``propext, ``Classical.choice, ``Quot.sound]

/-- What the compiler may put in the place of a definition. -/
def replaced (env : Environment) (name : Name) : Bool :=
  (Compiler.getImplementedBy? env name).isSome || isExtern env name ||
    (Compiler.CSimp.ext.getState env).map.contains name

def report (modules : List Name) : CoreM Unit := do
  let env ← getEnv
  for (name, info) in env.constants.map₁.toList do
    let some index := env.getModuleIdxFor? name | continue
    let home := env.header.moduleNames[index.toNat]!
    unless modules.contains home do continue
    let axioms := (← collectAxioms name).toList
    -- What Lean makes by itself, such as `Plan.mk.injEq`, has no place in the source.
    let written := (← findDeclarationRanges? name).isSome && !env.isProjectionFn name
    let promise := info matches .thmInfo _ && written && !isPrivateName name
    let replaced := written && replaced env name
    if promise || replaced || axioms.any (!usual.contains ·) then
      IO.println <| Json.compress <| .mkObj [
        ("name", toString (privateToUserName name)),
        ("module", toString home),
        ("theorem", promise),
        ("replaced", replaced),
        ("axioms", toJson (axioms.map toString |>.mergeSort))]

def main (modules : List String) : IO Unit := do
  initSearchPath (← findSysroot)
  let modules := modules.map String.toName
  let env ← importModules (modules.toArray.map ({ module := · })) {}
  let _ ← (report modules).toIO { fileName := "", fileMap := default } { env }
