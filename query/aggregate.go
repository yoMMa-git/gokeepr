package query

import "math"

type Aggregator interface {
	Calc(x float64)
	Total() (float64, error)
}

type aggregate struct {
	fn    AggFunc
	count uint64
	value float64
}

func newAggregate(fn AggFunc) (*aggregate, error) {
	switch fn {
	case AggCount, AggMin, AggMax, AggAvg, AggSum:
		return &aggregate{fn: fn}, nil
	}
	return nil, invalid("unknown aggregate %s", fn)
}
func (a *aggregate) Calc(x float64) {
	switch a.fn {
	case AggSum, AggAvg:
		a.value += x
	case AggMin:
		if a.count == 0 || x < a.value {
			a.value = x
		}
	case AggMax:
		if a.count == 0 || x > a.value {
			a.value = x
		}
	}
	a.count++
}
func (a *aggregate) Total() (float64, error) {
	if a.fn == AggCount {
		return float64(a.count), nil
	}
	v := a.value
	if a.fn == AggAvg && a.count > 0 {
		v /= float64(a.count)
	}
	if math.IsInf(v, 0) || math.IsNaN(v) {
		return 0, invalid("aggregate overflow")
	}
	return v, nil
}
