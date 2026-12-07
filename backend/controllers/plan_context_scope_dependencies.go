package controllers

import (
	"context"

	"github.com/diggerhq/digger/libs/digger_config"
)

// uncertainDependencyNames certifies the existing handler traversal. It walks
// breadth-first from each root and terminates that walk on a previously
// selected vertex. In a converging DAG a sibling may therefore be skipped,
// depending on Go map iteration. Only report a set when every possible
// candidate relevant to the request has a guaranteed visit.
func uncertainDependencyNames(ctx context.Context, projects, direct []digger_config.Project) (map[string]bool, error) {
	uncertain := map[string]bool{}
	parents := map[string][]string{}
	children := map[string][]string{}
	var roots, queue []string
	converging := false
	for _, p := range projects {
		parents[p.Name] = p.DependencyProjects
		if len(p.DependencyProjects) == 0 {
			roots = append(roots, p.Name)
		}
		converging = converging || len(p.DependencyProjects) > 1
		for _, parent := range p.DependencyProjects {
			children[parent] = append(children[parent], p.Name)
		}
	}
	if !converging || len(direct) == 0 {
		return uncertain, nil
	}

	seed := map[string]bool{}
	for _, p := range direct {
		queue = append(queue, p.Name)
		seed[p.Name] = true
		uncertain[p.Name] = true
	}
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		for _, child := range children[name] {
			if !uncertain[child] {
				uncertain[child] = true
				queue = append(queue, child)
			}
		}
	}
	// Each root's BFS visits levels in distance order. A previously selected
	// candidate can terminate a walk only when another root can also reach it.
	type visit struct {
		name  string
		depth int
	}
	var walks [][]visit
	reaches := map[string]int{}
	for _, root := range roots {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		walk := []visit{{root, 0}}
		seen := map[string]bool{root: true}
		for i := 0; i < len(walk); i++ {
			v := walk[i]
			reaches[v.name]++
			for _, child := range children[v.name] {
				if !seen[child] {
					walk = append(walk, visit{child, v.depth + 1})
					seen[child] = true
				}
			}
		}
		walks = append(walks, walk)
	}
	certain := map[string]bool{}
	for _, walk := range walks {
		cutoff := len(projects) + 1
		var collisions int
		for _, v := range walk {
			if v.depth > cutoff {
				break
			}
			if uncertain[v.name] && reaches[v.name] > 1 {
				cutoff = v.depth
				collisions++
			}
		}
		// A seed is present in the handler's impact map before any walk.
		// A non-seed parent can be relied on only if this walk already
		// selected it at a strictly earlier depth, for all sibling orders.
		selectedDepth := map[string]int{}
		for _, v := range walk {
			if v.depth > cutoff {
				break
			}
			if v.depth == cutoff && (collisions != 1 || reaches[v.name] < 2 || !uncertain[v.name]) {
				continue
			}
			selected := seed[v.name]
			for _, parent := range parents[v.name] {
				d, ok := selectedDepth[parent]
				if seed[parent] || (ok && d < v.depth) {
					selected = true
					break
				}
			}
			if selected {
				certain[v.name] = true
				selectedDepth[v.name] = v.depth
			}
		}
	}
	for name := range certain {
		delete(uncertain, name)
	}
	return uncertain, nil
}
